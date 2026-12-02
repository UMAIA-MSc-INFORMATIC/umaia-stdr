"""MQTT temporal processor and asynchronous SQLite collector."""
import threading,time,queue
from datetime import datetime,timezone
from pydantic import BaseModel,Field,ConfigDict,model_validator
from typing import Any,Literal
from .core import Bus,now,parse_time
from .storage import Repository,Collector
class SensorMessage(BaseModel):
    model_config=ConfigDict(extra='forbid')
    schema_version:Literal['1.0'];experiment_id:str;message_id:str;sequence_number:int=Field(ge=1);node_id:str;room_id:str;sensor_id:str
    sensor_type:Literal['luminosity','temperature','humidity','door','presence'];trigger_type:Literal['PERIODIC','EVENT'];value:Any;unit:str;temporal_class:Literal['SOFT','FIRM'];deadline_ms:int=Field(gt=0);configured_qos:int=Field(ge=0,le=2);degradation_profile:str;generated_at_utc:datetime;publish_requested_at_utc:datetime;simulated_delay_ms:int;simulated_drop:bool
    @model_validator(mode='after')
    def semantic(self):
        periodic=self.sensor_type in ('luminosity','temperature','humidity')
        if periodic!=(self.temporal_class=='SOFT') or periodic!=(self.trigger_type=='PERIODIC'):raise ValueError('Sensor semantic mismatch')
        return self
class Metric:
    def __init__(self,m,received,processed,duplicate):
        self.experiment_id=m.experiment_id;self.message_id=m.message_id;self.node_id=m.node_id;self.room_id=m.room_id;self.sensor_id=m.sensor_id;self.sensor_type=m.sensor_type;self.sequence_number=m.sequence_number
        self.generated_at_utc=m.generated_at_utc;self.received_at_utc=received;self.processed_at_utc=processed
        self.latency_ms=(processed-m.generated_at_utc).total_seconds()*1000;self.deadline_ms=m.deadline_ms;self.deadline_met=0<=self.latency_ms<=m.deadline_ms;self.duplicate=duplicate;self.clock_anomaly=self.latency_ms<0;self.operationally_accepted=not duplicate and not self.clock_anomaly and (m.temporal_class=='SOFT' or self.deadline_met);self.configured_qos=m.configured_qos;self.degradation_profile=m.degradation_profile
class Processor:
    def __init__(self,config,bus=None):
        self.repo=Repository(config['central']['database_path']);self.collector=Collector(self.repo);self.collector.start();self.seen=set();self.invalid=0;self.received=0
        self.bus=bus or Bus(config['mqtt'],'sdtr-processor')
        for topic in ('sdtr/telemetry/+/+','sdtr/events/+/+'):
            self.bus.subscribe(topic,self.handle,qos=1)
    def handle(self,topic,payload):
        received=datetime.now(timezone.utc)
        try:
            m=SensorMessage.model_validate(payload)
            if topic!=f"sdtr/{'events' if m.trigger_type=='EVENT' else 'telemetry'}/{m.room_id}/{m.sensor_type}":raise ValueError('Topic mismatch')
            duplicate=m.message_id in self.seen;self.seen.add(m.message_id)
            processed=datetime.now(timezone.utc)
            metric=Metric(m,received,processed,duplicate);self.collector.put(metric);self.received+=1
        except Exception as ex:self.invalid+=1;print('INVALID_MESSAGE',ex,flush=True)
    def close(self):
        self.bus.close();self.collector.stop();self.repo.close()
