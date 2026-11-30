"""Small local controller UI and API."""
from fastapi import FastAPI,HTTPException
from fastapi.responses import HTMLResponse
from .bus import InMemoryBus
from .coordinator import Coordinator
from .room_simulator import build_manifest
app=FastAPI(title='SDTR Experiment Controller',version='1.0.0'); state={'coordinator':None,'manifest':None}; bus=InMemoryBus()
@app.get('/',response_class=HTMLResponse)
def index(): return '<h1>SDTR Experiment Controller</h1><p>Use <a href="/docs">/docs</a> to configure and run experiments.</p>'
@app.get('/api/health')
def health(): return {'status':'ok','component':'controller'}
@app.post('/api/experiments/prepare')
def prepare(config:dict):
 try:
  c=Coordinator(bus,config); c.prepare(); state['coordinator']=c; state['manifest']=build_manifest(config); return {'state':c.state,'manifest':state['manifest']}
 except Exception as e: raise HTTPException(422,str(e))
@app.post('/api/nodes/{node_id}/ready')
def ready(node_id:str):
 if not state['coordinator']: raise HTTPException(409,'no prepared experiment')
 state['coordinator'].mark_ready(node_id); return {'state':state['coordinator'].state}
@app.post('/api/experiments/start')
def start():
 if not state['coordinator']: raise HTTPException(409,'no prepared experiment')
 try: return {'state':state['coordinator'].state,'command':state['coordinator'].start().model_dump(mode='json')}
 except RuntimeError as e: raise HTTPException(409,str(e))
