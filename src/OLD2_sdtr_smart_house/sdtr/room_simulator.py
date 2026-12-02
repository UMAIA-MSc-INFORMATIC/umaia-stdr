"""Creates and supervises three periodic sensor processes per virtual room."""
import argparse,subprocess,sys,time
from .config import load

def manifest(cfg):
    e=cfg["experiment_model"]; rooms=[]
    for i in range(1,e.room_count+1):
        room=f"{cfg['central']['room_prefix']}.{i:02d}"; rooms.append({"room_id":room,"sensors":[f"{room}-{x}" for x in ("luminosity","temperature","humidity")]})
    return rooms
def main(argv=None):
    p=argparse.ArgumentParser(description="SDTR Room Simulator"); p.add_argument("--config",default="config/core.yaml"); p.add_argument("--count",type=int,default=0); a=p.parse_args(argv); cfg=load(a.config); procs=[]
    for room in manifest(cfg):
        for typ in ("luminosity","temperature","humidity"):
            cmd=[sys.executable,"-m","sdtr.sensor_runner","--config",a.config,"--type",typ,"--node-id",cfg["central"]["node_id"],"--room-id",room["room_id"]]
            if a.count: cmd += ["--count",str(a.count)]
            procs.append(subprocess.Popen(cmd))
    print(f"ROOM_SIMULATOR_STARTED rooms={len(manifest(cfg))} sensors={len(procs)}")
    try:
        for q in procs: q.wait()
    except KeyboardInterrupt:
        for q in procs: q.terminate()
    return max((q.returncode or 0 for q in procs),default=0)
if __name__=="__main__": raise SystemExit(main())
