"""Executable MQTT -> processor -> async collector -> SQLite pipeline."""
import argparse,time
from pydantic import ValidationError
from .config import load
from .bus import make_bus
from .processor import MessageProcessor
from .storage import Repository,Collector
from .topics import TELEMETRY,EVENTS

def main(argv=None):
    p=argparse.ArgumentParser(description="SDTR Message Processor"); p.add_argument("--config",default="config/core.yaml"); p.add_argument("--experiment-id"); a=p.parse_args(argv)
    cfg=load(a.config); exp=a.experiment_id or cfg["experiment_model"].experiment_id; repo=Repository(cfg["central"]["database_path"]); collector=Collector(repo,cfg["central"]["queue_max_size"],cfg["central"]["storage_batch_size"],cfg["central"]["storage_flush_ms"]); collector.start(); proc=MessageProcessor(exp)
    bus=make_bus(cfg,"windows-central-message-processor")
    def on_message(topic,payload):
        try:
            m=proc.handle(topic,payload)
            if m is None: print(f"REJECTED foreign experiment topic={topic}"); return
            collector.put(m); print(f"PROCESSED sensor={m.sensor_id} seq={m.sequence_number} latency_ms={m.latency_ms:.3f} deadline_met={m.deadline_met} duplicate={m.duplicate}")
        except ValidationError as e: proc.invalid+=1; print(f"REJECTED schema topic={topic} errors={e.error_count()}")
        except Exception as e: print(f"PROCESSING_ERROR {type(e).__name__}: {e}")
    bus.subscribe(TELEMETRY,on_message,1); bus.subscribe(EVENTS,on_message,1)
    print(f"PROCESSOR_READY experiment={exp} database={cfg['central']['database_path']}")
    try: bus.loop_forever()
    finally:
        bus.close(); collector.stop(); print(f"PROCESSOR_STOPPED stored={repo.count(exp)} rejected={proc.rejected} invalid={proc.invalid} max_queue={collector.max_depth}"); print("SUMMARY",repo.summary(exp))
    return 0
if __name__=="__main__": raise SystemExit(main())
