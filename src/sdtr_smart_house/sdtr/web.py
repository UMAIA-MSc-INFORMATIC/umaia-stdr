"""SDTR Web Experiment Controller with readable metrics and experiment history.

Drop-in replacement for sdtr/web.py from v2.0. Uses the existing SQLite schema,
MQTT Bus, Processor and Coordinator. No new Python dependencies.
"""
from __future__ import annotations
import copy
import sqlite3
import threading
from pathlib import Path
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from .core import load, Bus, validate_experiment
from .coordinator import Coordinator
from .processor import Processor
from .database import create_connection

app = FastAPI(title="SDTR Experiment Controller", version="2.1.0")
state = {"config": None, "bus": None, "processor": None, "coordinator": None, "thread": None}


def _connection():
    path = Path(state["config"]["central"]["database_path"])
    return create_connection(database_path=str(path), check_same_thread=True)


def _percentile(values, percentile):
    if not values:
        return None
    ordered = sorted(values)
    index = (len(ordered) - 1) * percentile
    lo = int(index)
    hi = min(lo + 1, len(ordered) - 1)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (index - lo), 3)


def _details(experiment_id):
    with _connection() as db:
        rows = db.execute("""SELECT node_id,sensor_id,sensor_type,latency_ms,
                 deadline_met,duplicate,clock_anomaly FROM metrics
                 WHERE experiment_id=?""", (experiment_id,)).fetchall()
        summaries = db.execute("""SELECT sensor_id,generated_count,publish_attempt_count,
                 published_count,simulated_drop_count,publish_error_count
                 FROM producer_summaries WHERE experiment_id=?""", (experiment_id,)).fetchall()
    counters = {row[0]: dict(generated=row[1], attempts=row[2], published=row[3],
                            simulated_drops=row[4], publish_errors=row[5]) for row in summaries}
    groups = {}
    for node, sensor, typ, latency, deadline_met, duplicate, anomaly in rows:
        key = (node, sensor, typ)
        g = groups.setdefault(key, dict(node_id=node, sensor_id=sensor, sensor_type=typ,
                  received=0, unique_received=0, duplicates=0, clock_anomalies=0,
                  valid_latency=[], deadline_met=0, deadline_missed=0))
        g['received'] += 1
        g['duplicates'] += int(duplicate or 0)
        g['clock_anomalies'] += int(anomaly or 0)
        if not duplicate:
            g['unique_received'] += 1
            if not anomaly and latency is not None and latency >= 0:
                g['valid_latency'].append(float(latency))
                if deadline_met: g['deadline_met'] += 1
                else: g['deadline_missed'] += 1
    results = []
    for g in groups.values():
        latencies = g.pop('valid_latency')
        g.update(mean_ms=round(sum(latencies)/len(latencies),3) if latencies else None,
                 p95_ms=_percentile(latencies,.95),p99_ms=_percentile(latencies,.99),
                 min_ms=round(min(latencies),3) if latencies else None,
                 max_ms=round(max(latencies),3) if latencies else None,
                 valid_latency_count=len(latencies))
        producer = counters.get(g['sensor_id'])
        g['producer'] = producer
        g['post_publish_missing'] = max(0, producer['published'] - g['unique_received']) if producer else None
        results.append(g)
    totals = dict(received=len(rows), unique_received=sum(not bool(row[5]) for row in rows),
                  duplicates=sum(bool(row[5]) for row in rows),
                  clock_anomalies=sum(bool(row[6]) for row in rows),
                  deadline_met=sum(x['deadline_met'] for x in results),
                  deadline_missed=sum(x['deadline_missed'] for x in results),
                  producer_summaries=len(summaries),
                  post_publish_missing=sum(x['post_publish_missing'] for x in results if x['post_publish_missing'] is not None))
    totals['deadline_unassessable'] = totals['clock_anomalies']
    return dict(experiment_id=experiment_id, totals=totals,
                sensors=sorted(results,key=lambda x:(x['node_id'],x['sensor_id'])),
                note='Latency statistics exclude clock anomalies and duplicates. Deadline outcomes are only classified for valid latencies. Missing is computed only where producer summaries exist.')


@app.on_event('startup')
def startup():
    cfg = load('config/core.yaml')
    state['config'] = cfg
    bus = Bus(cfg['mqtt'], 'sdtr-controller')
    state['bus'] = bus
    state['processor'] = Processor(cfg)
    state['coordinator'] = Coordinator(bus, state['processor'].repo)


@app.on_event('shutdown')
def shutdown():
    if state['processor']: state['processor'].close()
    if state['bus']: state['bus'].close()


@app.get('/', response_class=HTMLResponse)
def index():
    return HTML


@app.get('/api/status')
def status():
    c = state['coordinator']
    return dict(state=c.state,experiment_id=c.current['experiment_id'] if c.current else None,
                events=c.log[-40:])


@app.get('/api/metrics')
def metrics():
    c = state['coordinator']
    exp = c.current['experiment_id'] if c.current else None
    if not exp: return dict(experiment_id=None,totals={},sensors=[])
    return _details(exp)


@app.get('/api/experiments')
def experiments():
    with _connection() as db:
        rows = db.execute('''SELECT experiment_id, COUNT(*) AS messages
                 FROM metrics GROUP BY experiment_id ORDER BY experiment_id DESC''').fetchall()
        summary_ids = db.execute('''SELECT experiment_id, COUNT(*)
                 FROM producer_summaries GROUP BY experiment_id''').fetchall()
    counts = dict(summary_ids)
    return [dict(experiment_id=x, messages=n, producer_summaries=counts.get(x,0)) for x,n in rows]


@app.get('/api/experiments/{experiment_id}')
def experiment_details(experiment_id: str):
    result = _details(experiment_id)
    if result['totals']['received'] == 0 and result['totals']['producer_summaries'] == 0:
        raise HTTPException(404, 'Experiment not found')
    return result

def run_experiment_safely(config):
    coordinator = state["coordinator"]

    try:
        coordinator.run(config)

    except Exception as error:
        coordinator.state = "FAILED"
        coordinator.record(
            f"EXPERIMENT_FAILED "
            f"error={type(error).__name__}: {error}"
        )

@app.post('/api/experiments/start')
def start(body: dict):
    from fastapi import HTTPException
    import copy
    repetitions = body.get('repetitions', 1)
    if isinstance(repetitions, bool) or not isinstance(repetitions, int) or not 1 <= repetitions <= 50:
        raise HTTPException(422, 'repetitions must be an integer between 1 and 50')
    config = copy.deepcopy(state['config']['experiment'])
    config.update({k: v for k, v in body.items() if k != 'repetitions'})
    try:
        validate_experiment(config)
        result = _sdtr_batch().start(config, repetitions)
    except RuntimeError as error:
        raise HTTPException(409, str(error))
    except ValueError as error:
        raise HTTPException(422, str(error))
    return {'experiment_id': config['experiment_id'], 'repetitions': repetitions,
            'state': result['state'], 'run_ids': [f"{config['experiment_id']}-REP{i:02d}" for i in range(1, repetitions + 1)]}



@app.post('/api/experiments/abort')
def abort():
    _sdtr_batch().abort()
    return {'ok': True}



HTML = r'''<!doctype html><html lang="pt"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>SDTR Controller</title><style>
:root{font-family:system-ui,Segoe UI,sans-serif;color:#14243b;background:#f4f7fb}*{box-sizing:border-box}body{max-width:1180px;margin:0 auto;padding:20px}header{background:#19385e;color:white;border-radius:12px;padding:20px}section{background:white;border-radius:12px;padding:18px;margin-top:16px;box-shadow:0 2px 10px #dce3ee}nav{display:flex;gap:10px;margin-top:15px}nav button{background:#e6edf6;color:#14243b}nav button.active{background:#1768b5;color:white}button{border:0;background:#1768b5;color:white;padding:10px 14px;border-radius:7px;cursor:pointer}button:focus,input:focus,select:focus{outline:2px solid #1479d1}input,select{padding:8px;border:1px solid #abb8c8;border-radius:6px;max-width:100%}label{display:inline-flex;flex-direction:column;gap:4px;margin:7px;min-width:120px}table{border-collapse:collapse;width:100%;font-size:13px}th,td{border-bottom:1px solid #e4eaf2;padding:9px;text-align:left}th{background:#edf3fa} .scroll{overflow-x:auto}.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px}.card{background:#edf3fa;border-radius:9px;padding:14px}.card strong{display:block;font-size:24px}.muted{color:#526479;font-size:13px}.warn{color:#a44b00}.good{color:#087443}.hidden{display:none}pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:260px;overflow:auto}#feedback{min-height:24px}
</style></head><body><header><h1>SDTR Smart House</h1><p>Web Experiment Controller · MQTT · Métricas e histórico</p></header><nav><button id="tab-run" class="active" type="button">Execução</button><button id="tab-history" type="button">Resultados por experimento</button></nav><main><section id="run"><h2>Configurar experimento</h2><label>ID<input id="id" value="PILOT-WEB-002"></label><label>Modo<select id="mode"><option>CORE</option><option>COMPLEMENTARY</option></select></label><label>QoS<select id="qos"><option>0</option><option selected>1</option><option>2</option></select></label><label>Quartos<select id="rooms"><option>1</option><option>5</option><option>10</option><option>20</option></select></label><label>Duração (s)<input id="duration" type="number" min="1" max="86400" value="60"></label><label>Degradação<select id="profile"><option>ByPass</option><option>Medium_Signal</option><option>Poor_Signal</option></select></label><p><label>Repetições<input id="repetitions" type="number" min="1" max="50" step="1" value="5"></label><button id="start" type="button">Prepare & Start</button> <button id="abort" type="button">Abort</button></p><p id="feedback" role="status"></p><p id="batch-progress" role="status">Repetições: aguardando</p><h2>Estado: <span id="status">A carregar</span></h2><pre id="events"></pre><h2>Métricas do ensaio atual</h2><div id="live"></div></section><section id="history" class="hidden"><h2>Resultados por experimento</h2><p class="muted">Seleciona um ID para consultar os resultados persistidos no SQLite, incluindo pilotos anteriores.</p><label>Experimento<select id="experiment-select"></select></label><button id="refresh-history" type="button">Atualizar lista</button><div id="historical"></div></section></main><script>
const root=document;const el=id=>root.getElementById(id);const safe=x=>String(x??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));const num=x=>x==null?'—':Number(x).toLocaleString('pt-PT');const ms=x=>x==null?'—':Number(x).toLocaleString('pt-PT',{maximumFractionDigits:2})+' ms';
async function api(url,options){const response=await fetch(url,options);const data=await response.json();if(!response.ok)throw Error(data.detail||'Erro HTTP '+response.status);return data}
function render(data){if(!data||!data.totals||!data.totals.received)return '<p class="muted">Sem métricas para este experimento.</p>';const t=data.totals;let cards=[['Recebidas',t.received],['Únicas',t.unique_received],['Duplicações',t.duplicates],['Anomalias de relógio',t.clock_anomalies],['Deadlines cumpridos*',t.deadline_met],['Deadlines falhados*',t.deadline_missed],['Perdas após publicação**',t.post_publish_missing],['Resumos de produtores',t.producer_summaries]];let html='<div class="cards">'+cards.map(([name,v])=>'<div class="card"><span>'+safe(name)+'</span><strong>'+num(v)+'</strong></div>').join('')+'</div>';html+='<p class="muted">* Excluem latências negativas e duplicações. ** Calculadas apenas para sensores com resumo do produtor. Latências válidas excluem anomalias de relógio.</p><div class="scroll"><table><thead><tr><th>Nó</th><th>Sensor</th><th>Recebidas</th><th>Únicas</th><th>Latência média</th><th>P95</th><th>P99</th><th>Deadline OK</th><th>Falhas</th><th>Anomalias</th><th>Perdas</th></tr></thead><tbody>';for(const s of data.sensors){html+='<tr>'+[s.node_id,s.sensor_id,num(s.received),num(s.unique_received),ms(s.mean_ms),ms(s.p95_ms),ms(s.p99_ms),num(s.deadline_met),num(s.deadline_missed),num(s.clock_anomalies),s.post_publish_missing==null?'—':num(s.post_publish_missing)].map(v=>'<td>'+safe(v)+'</td>').join('')+'</tr>'}return html+'</tbody></table></div>'}
function tab(name){el('run').classList.toggle('hidden',name!=='run');el('history').classList.toggle('hidden',name!=='history');el('tab-run').classList.toggle('active',name==='run');el('tab-history').classList.toggle('active',name==='history');if(name==='history')loadHistory()}
async function refreshBatch(){try{const b=await api('/api/batch/status');el('batch-progress').textContent='Repetições: '+b.completed+'/'+b.repetitions+' | '+b.state+(b.current_id?' | '+b.current_id:'')+(b.error?' | '+b.error:'')}catch(error){el('batch-progress').textContent='Estado das repetições indisponível: '+error.message}setTimeout(refreshBatch,3000)}refreshBatch();
el('tab-run').addEventListener('click',()=>tab('run'));el('tab-history').addEventListener('click',()=>tab('history'));
el('start').addEventListener('click',async()=>{try{const payload={experiment_id:el('id').value.trim(),mode:el('mode').value,qos:Number(el('qos').value),room_count:Number(el('rooms').value),duration_seconds:Number(el('duration').value),degradation_profile:el('profile').value,repetitions:Number(el('repetitions').value)};if(!payload.experiment_id)throw Error('Indica o ID');await api('/api/experiments/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});el('feedback').textContent='Experimento preparado';}catch(error){el('feedback').textContent=error.message}});
el('abort').addEventListener('click',async()=>{try{await api('/api/experiments/abort',{method:'POST'});el('feedback').textContent='ABORT enviado'}catch(error){el('feedback').textContent=error.message}});
async function refresh(){try{const s=await api('/api/status');el('status').textContent=s.state+' · '+(s.experiment_id||'Nenhum');el('events').textContent=s.events.map(x=>x.at+' '+x.message).join(String.fromCharCode(10));el('live').innerHTML=render(await api('/api/metrics'))}catch(error){el('status').textContent='Erro: '+error.message}}
async function loadHistory(){try{const items=await api('/api/experiments');const select=el('experiment-select');const previous=select.value;select.replaceChildren();for(const item of items){const option=document.createElement('option');option.value=item.experiment_id;option.textContent=item.experiment_id+' ('+item.messages+' mensagens)';select.appendChild(option)}if(items.some(x=>x.experiment_id===previous))select.value=previous;await loadSelected()}catch(error){el('historical').textContent=error.message}}
async function loadSelected(){const id=el('experiment-select').value;if(!id){el('historical').textContent='Ainda não existem experimentos persistidos.';return}try{el('historical').innerHTML=render(await api('/api/experiments/'+encodeURIComponent(id)))}catch(error){el('historical').textContent=error.message}}
el('experiment-select').addEventListener('change',loadSelected);el('refresh-history').addEventListener('click',loadHistory);async function pollingLoop() {try {await refresh();} finally {setTimeout(pollingLoop, 3000);}}pollingLoop();
</script></body></html>'''

# SDTR_BATCH_REPETITIONS_V1
from .batch import BatchRunner
_sdtr_batch_instance = None

def _sdtr_batch():
    global _sdtr_batch_instance
    if _sdtr_batch_instance is None:
        _sdtr_batch_instance = BatchRunner(state['coordinator'], state['config']['central']['database_path'], 5)
    return _sdtr_batch_instance

@app.get('/api/batch/status')
def batch_status():
    return _sdtr_batch().snapshot()
