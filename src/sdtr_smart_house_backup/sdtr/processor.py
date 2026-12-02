"""Synchronous processing boundary. Storage happens after processed_at_utc."""
from datetime import datetime,timezone
from .contracts import SensorMessage,ProcessedMetric
class MessageProcessor:
    def __init__(self,experiment): self.experiment=experiment; self.seen=set(); self.rejected=0; self.invalid=0
    def handle(self,topic,payload):
        received=datetime.now(timezone.utc); m=SensorMessage.model_validate_json(payload)
        if m.experiment_id!=self.experiment: self.rejected+=1; return None
        duplicate=m.message_id in self.seen; self.seen.add(m.message_id); processed=datetime.now(timezone.utc); latency=(processed-m.generated_at_utc).total_seconds()*1000; anomaly=latency<0; met=(not anomaly and latency<=m.deadline_ms); accepted=(not duplicate and not anomaly and (m.temporal_class=="SOFT" or met))
        return ProcessedMetric(experiment_id=m.experiment_id,message_id=m.message_id,node_id=m.node_id,room_id=m.room_id,sensor_id=m.sensor_id,sensor_type=m.sensor_type,sequence_number=m.sequence_number,generated_at_utc=m.generated_at_utc,received_at_utc=received,processed_at_utc=processed,latency_ms=latency,deadline_ms=m.deadline_ms,deadline_met=met,duplicate=duplicate,operationally_accepted=accepted,configured_qos=m.configured_qos,degradation_profile=m.degradation_profile,clock_anomaly=anomaly)
