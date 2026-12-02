"""Builds the room manifest. Process spawning is isolated from experiment contracts."""
from .contracts import ExperimentConfig
PERIODIC=('luminosity','temperature','humidity')
def room_id(prefix,index): return f"{prefix}.{index:02d}"
def build_manifest(config,prefix='T1'):
 c=ExperimentConfig.model_validate(config); rooms=[]
 for i in range(1,c.room_count+1):
  rid=room_id(prefix,i); sensors=[]
  for typ in PERIODIC:
   sid=f"{rid}-{typ}"; profile=c.sensor_overrides.get(sid,c.default_degradation); sensors.append({'room_id':rid,'sensor_id':sid,'sensor_type':typ,'degradation_profile':profile,'qos':c.qos})
  rooms.append({'room_id':rid,'sensors':sensors})
 return {'experiment_id':c.experiment_id,'room_count':c.room_count,'sensor_count':3*c.room_count,'rooms':rooms}
