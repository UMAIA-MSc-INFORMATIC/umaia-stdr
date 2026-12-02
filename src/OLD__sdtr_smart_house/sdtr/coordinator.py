"""Experiment lifecycle coordinator; never enters the telemetry measurement path."""
from datetime import datetime,timezone,timedelta
from .contracts import ExperimentConfig, StartCommand
class Coordinator:
 def __init__(self,bus,config): self.bus=bus; self.config=ExperimentConfig.model_validate(config); self.ready=set(); self.state='DRAFT'
 def prepare(self): self.state='WAITING_FOR_NODES'; self.bus.publish('sdtr/control/config',self.config.model_dump_json(),qos=1,retain=True)
 def mark_ready(self,node_id): self.ready.add(node_id); self.state='READY' if set(self.config.required_nodes)<=self.ready else 'WAITING_FOR_NODES'
 def start(self,now=None):
  if self.state!='READY': raise RuntimeError('all required nodes must be READY')
  now=now or datetime.now(timezone.utc); start=now+timedelta(seconds=self.config.start_delay_seconds); cmd=StartCommand(experiment_id=self.config.experiment_id,start_at_utc=start,stop_at_utc=start+timedelta(seconds=self.config.duration_seconds)); self.bus.publish('sdtr/control/start',cmd.model_dump_json(),qos=1,retain=False); self.state='SCHEDULED'; return cmd
