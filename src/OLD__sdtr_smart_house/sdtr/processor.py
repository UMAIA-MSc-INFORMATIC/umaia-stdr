"""Synchronous temporal decision; persistence deliberately remains outside this path."""
from datetime import datetime, timezone
from .contracts import SensorMessage, ProcessedMetric
class MessageProcessor:
 def __init__(self,expected_experiment): self.expected=expected_experiment; self.seen=set(); self.metrics=[]; self.rejected=0
 def handle(self,topic,payload):
  received=datetime.now(timezone.utc); m=SensorMessage.model_validate_json(payload)
  if m.experiment_id!=self.expected: self.rejected+=1; return None
  duplicate=m.message_id in self.seen; self.seen.add(m.message_id); processed=datetime.now(timezone.utc); latency=(processed-m.generated_at_utc).total_seconds()*1000; met=latency<=m.deadline_ms
  metric=ProcessedMetric(experiment_id=m.experiment_id,message_id=m.message_id,sensor_id=m.sensor_id,sensor_type=m.sensor_type,sequence_number=m.sequence_number,received_at_utc=received,processed_at_utc=processed,latency_ms=latency,deadline_ms=m.deadline_ms,deadline_met=met,duplicate=duplicate,operationally_accepted=(not duplicate and (m.temporal_class=='SOFT' or met)))
  self.metrics.append(metric); return metric
