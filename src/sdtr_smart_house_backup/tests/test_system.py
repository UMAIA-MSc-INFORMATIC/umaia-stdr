from pathlib import Path
import yaml,tempfile
from pydantic import ValidationError
from sdtr.contracts import ExperimentConfig
from sdtr.bus import InMemoryBus
from sdtr.degradation import Degrader
from sdtr.sensors import Sensor
from sdtr.processor import MessageProcessor
from sdtr.storage import Repository,Collector
from sdtr.room_simulator import manifest

def raw(): return yaml.safe_load(Path('config/core.yaml').read_text())
def exp(**x):
 d=raw()['experiment']; d.update(x); return ExperimentConfig(schema_version='1.0',**d)
def test_core_guardrails():
 assert exp(qos=0).qos==0
 try: exp(qos=2); assert False
 except ValidationError: pass
 try: exp(degradation_profile='Poor_Signal'); assert False
 except ValidationError: pass
def test_manifest_20_rooms():
 c=raw(); c['experiment_model']=exp(room_count=20); assert len(manifest(c))==20 and sum(len(x['sensors']) for x in manifest(c))==60
def test_all_sensor_contracts_and_processing():
 c=raw(); b=InMemoryBus(); p=MessageProcessor(c['experiment']['experiment_id']); out=[]; b.subscribe('sdtr/telemetry/+/+',lambda t,x:out.append(p.handle(t,x))); b.subscribe('sdtr/events/+/+',lambda t,x:out.append(p.handle(t,x)))
 for typ in ('luminosity','temperature','humidity','door','presence'):
  d=Degrader('ByPass',c['degradation_profiles']['ByPass'],1); Sensor(b,c,'node','T1.01',typ,c['experiment']['experiment_id'],1,1,d).emit(False)
 assert len(out)==5 and all(m and not m.duplicate for m in out)
def test_duplicate_detection():
 c=raw(); b=InMemoryBus(); p=MessageProcessor('EXP'); d=Degrader('ByPass',c['degradation_profiles']['ByPass'],1); s=Sensor(b,c,'n','r','temperature','EXP',1,1,d); m=s.emit(False); a=p.handle('',m.model_dump_json()); z=p.handle('',m.model_dump_json()); assert not a.duplicate and z.duplicate and not z.operationally_accepted
def test_storage_roundtrip(tmp_path):
 c=raw(); b=InMemoryBus(); p=MessageProcessor('EXP'); d=Degrader('ByPass',c['degradation_profiles']['ByPass'],1); m=Sensor(b,c,'n','r','temperature','EXP',1,1,d).emit(False); metric=p.handle('',m.model_dump_json()); repo=Repository(str(tmp_path/'x.sqlite')); repo.save_many([metric]); assert repo.count('EXP')==1
def test_deterministic_degradation():
 c=raw(); a=Degrader('Medium_Signal',c['degradation_profiles']['Medium_Signal'],9); b=Degrader('Medium_Signal',c['degradation_profiles']['Medium_Signal'],9); assert [a.apply(False) for _ in range(5)]==[b.apply(False) for _ in range(5)]
