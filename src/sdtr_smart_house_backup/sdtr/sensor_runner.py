"""Executable single sensor; supports finite count or Coordinator-controlled mode later."""
import argparse,time,hashlib
from .config import load
from .bus import make_bus
from .degradation import Degrader
from .sensors import Sensor

def main(sensor_type=None,argv=None):
    p=argparse.ArgumentParser(description="SDTR sensor"); p.add_argument("--config",default="config/core.yaml"); p.add_argument("--type",choices=["luminosity","temperature","humidity","door","presence"],default=sensor_type); p.add_argument("--node-id"); p.add_argument("--room-id"); p.add_argument("--experiment-id"); p.add_argument("--qos",type=int,choices=[0,1,2]); p.add_argument("--count",type=int,default=0)
    a=p.parse_args(argv); cfg=load(a.config); e=cfg["experiment_model"]; typ=a.type; node=a.node_id or cfg["central"]["node_id"]; room=a.room_id or f"{cfg['central']['room_prefix']}.01"; exp=a.experiment_id or e.experiment_id; qos=e.qos if a.qos is None else a.qos
    if e.mode=="CORE" and qos==2: raise SystemExit("CORE does not permit QoS 2")
    seed=e.random_seed+int(hashlib.sha256(f"{node}:{room}:{typ}".encode()).hexdigest()[:8],16); profile=e.degradation_profile; degrader=Degrader(profile,cfg["degradation_profiles"][profile],seed); bus=make_bus(cfg,f"{node}-{room}-{typ}"); sensor=Sensor(bus,cfg,node,room,typ,exp,qos,seed,degrader); n=0
    print(f"SENSOR_READY id={sensor.id} broker={cfg['mqtt']['host']}:{cfg['mqtt']['port']} qos={qos} profile={profile}")
    try:
        while a.count==0 or n<a.count:
            m=sensor.emit(True); n+=1; print(f"PUBLISHED sensor={sensor.id} seq={m.sequence_number} value={m.value} dropped={m.simulated_drop}")
            if a.count==0 or n<a.count: time.sleep(sensor.next_interval())
    except KeyboardInterrupt: pass
    finally: bus.close()
    print("SUMMARY",sensor.summary().model_dump_json()); return 0

if __name__=="__main__":
    raise SystemExit(main())
