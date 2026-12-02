"""CLI shared by all sensor executables."""
import argparse, json, time, yaml, hashlib
from pathlib import Path
from .bus import PahoBus
from .config import mqtt_settings
from .contracts import DegradationSpec
from .degradation import Degrader
from .sensors import Sensor
def run(sensor_type):
 p=argparse.ArgumentParser(description=f"SDTR {sensor_type} sensor simulator",epilog="Configuration precedence: CLI > environment > YAML > defaults.")
 p.add_argument('--broker-host'); p.add_argument('--broker-port',type=int); p.add_argument('--config',default='config/core.yaml'); p.add_argument('--profiles',default='config/degradation_profiles.yaml'); p.add_argument('--node-id',required=True); p.add_argument('--room-id',required=True); p.add_argument('--experiment-id',required=True); p.add_argument('--qos',type=int,choices=[0,1,2],default=0); p.add_argument('--degradation-profile',choices=['ByPass','Medium_Signal','Poor_Signal'],default='ByPass'); p.add_argument('--seed',type=int,default=52162); p.add_argument('--period',type=float); p.add_argument('--deadline-ms',type=int); p.add_argument('--count',type=int,default=0,help='0 means run continuously'); p.add_argument('--print-effective-config',action='store_true')
 a=p.parse_args(); settings=mqtt_settings(a.config,a.broker_host,a.broker_port); profiles=yaml.safe_load(Path(a.profiles).read_text())['profiles']; spec=DegradationSpec(**profiles[a.degradation_profile]); d=Degrader(spec,a.seed); d.profile=a.degradation_profile
 effective={**vars(a),'mqtt':{'host':settings['host'],'port':settings['port']}}
 if a.print_effective_config: print(json.dumps(effective,indent=2)); return
 bus=PahoBus(settings['host'],settings['port'],f"{a.node_id}-{a.room_id}-{sensor_type}"); sensor=Sensor(bus,sensor_type,a.node_id,a.room_id,a.experiment_id,a.qos,d,a.seed,a.period,a.deadline_ms)
 n=0
 try:
  while a.count==0 or n<a.count:
   sensor.emit(True); n+=1; time.sleep(sensor.spec['period'] or 1)
 except KeyboardInterrupt: pass
 print(sensor.summary().model_dump_json())
