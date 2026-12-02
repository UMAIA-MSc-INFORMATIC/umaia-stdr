"""Configures and schedules an experiment through MQTT control topics."""
import argparse,time
from datetime import datetime,timezone,timedelta
from .config import load
from .bus import make_bus
from .contracts import ControlConfig,StartCommand
from .topics import CONFIG,START

def main(argv=None):
    p=argparse.ArgumentParser(description="SDTR Experiment Coordinator"); p.add_argument("--config",default="config/core.yaml"); p.add_argument("--start",action="store_true"); a=p.parse_args(argv); cfg=load(a.config); e=cfg["experiment_model"]; bus=make_bus(cfg,"windows-central-coordinator"); bus.publish(CONFIG,ControlConfig(config=e).model_dump_json(),cfg["mqtt"]["control_qos"],True); print(f"CONFIG_PUBLISHED experiment={e.experiment_id}")
    if a.start:
        start=datetime.now(timezone.utc)+timedelta(seconds=e.start_delay_seconds); cmd=StartCommand(experiment_id=e.experiment_id,start_at_utc=start,stop_at_utc=start+timedelta(seconds=e.duration_seconds)); bus.publish(START,cmd.model_dump_json(),cfg["mqtt"]["control_qos"],False); print(f"START_PUBLISHED start={cmd.start_at_utc.isoformat()} stop={cmd.stop_at_utc.isoformat()}")
    bus.close(); return 0
if __name__=="__main__": raise SystemExit(main())
