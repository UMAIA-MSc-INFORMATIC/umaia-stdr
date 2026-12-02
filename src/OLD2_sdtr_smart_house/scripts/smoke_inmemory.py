import sys,tempfile,yaml
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from sdtr.bus import InMemoryBus
from sdtr.degradation import Degrader
from sdtr.sensors import Sensor
from sdtr.processor import MessageProcessor
from sdtr.storage import Repository
cfg=yaml.safe_load(Path('config/core.yaml').read_text()); e=cfg['experiment']; bus=InMemoryBus(); proc=MessageProcessor(e['experiment_id']); metrics=[]
def cb(t,p): metrics.append(proc.handle(t,p))
bus.subscribe('sdtr/telemetry/+/+',cb); bus.subscribe('sdtr/events/+/+',cb)
for typ in ('luminosity','temperature','humidity','door','presence'):
 d=Degrader('ByPass',cfg['degradation_profiles']['ByPass'],1); Sensor(bus,cfg,'node','T1.01',typ,e['experiment_id'],1,1,d).emit(False)
assert len(metrics)==5 and all(metrics)
with tempfile.TemporaryDirectory() as td:
 repo=Repository(str(Path(td)/'smoke.sqlite')); repo.save_many(metrics); assert repo.count(e['experiment_id'])==5
print({'status':'PASS','messages':len(metrics),'stored':5,'schema_errors':0})
