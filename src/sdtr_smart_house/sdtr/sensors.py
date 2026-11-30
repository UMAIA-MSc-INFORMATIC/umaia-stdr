"""Reusable sensor runtime. Five scripts below are thin, self-documenting entry points."""
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib, json, random
from .contracts import SensorMessage, ProducerSummary
from .topics import data_topic
SPECS={
 "luminosity":dict(period=1.0,deadline=800,unit="lux",temporal="SOFT",trigger="PERIODIC",lo=0,hi=1000,initial=300,step=40),
 "temperature":dict(period=2.0,deadline=1000,unit="C",temporal="SOFT",trigger="PERIODIC",lo=15,hi=30,initial=21,step=.3),
 "humidity":dict(period=5.0,deadline=2000,unit="percent",temporal="SOFT",trigger="PERIODIC",lo=30,hi=80,initial=50,step=1),
 "door":dict(period=None,deadline=500,unit="state",temporal="FIRM",trigger="EVENT"),
 "presence":dict(period=None,deadline=500,unit="state",temporal="FIRM",trigger="EVENT")}
class Sensor:
    def __init__(self,bus,sensor_type,node_id,room_id,experiment,qos,degrader,seed,period=None,deadline=None):
        self.bus=bus; self.type=sensor_type; self.node=node_id; self.room=room_id; self.id=f"{room_id}-{sensor_type}"; self.exp=experiment; self.qos=int(qos); self.degrader=degrader; self.spec=dict(SPECS[sensor_type]); self.spec['period']=period or self.spec['period']; self.spec['deadline']=deadline or self.spec['deadline']; self.rng=random.Random(seed); self.seq=0; self.value=self.spec.get('initial'); self.counts=dict(generated=0,attempted=0,published=0,dropped=0,errors=0)
    def _value(self):
        if self.type in {'luminosity','temperature','humidity'}:
            self.value=min(self.spec['hi'],max(self.spec['lo'],self.value+self.rng.uniform(-self.spec['step'],self.spec['step']))); return round(self.value,2)
        if self.type=='door': self.value='OPEN' if self.value!='OPEN' else 'CLOSED'; return self.value
        self.value='DETECTED' if self.value!='DETECTED' else 'CLEARED'; return self.value
    def emit(self,sleep_degradation=False):
        self.seq+=1; self.counts['generated']+=1; generated=datetime.now(timezone.utc); result=self.degrader.apply(sleep_degradation); value=self._value()
        mid=f"{self.exp}:{self.id}:{self.seq:06d}"; now=datetime.now(timezone.utc)
        msg=SensorMessage(experiment_id=self.exp,message_id=mid,sequence_number=self.seq,node_id=self.node,room_id=self.room,sensor_id=self.id,sensor_type=self.type,trigger_type=self.spec['trigger'],value=value,unit=self.spec['unit'],temporal_class=self.spec['temporal'],deadline_ms=self.spec['deadline'],configured_qos=self.qos,degradation_profile=self.degrader.profile,generated_at_utc=generated,publish_requested_at_utc=now,simulated_delay_ms=result.delay_ms,simulated_drop=result.dropped)
        if result.dropped: self.counts['dropped']+=1; return msg
        self.counts['attempted']+=1
        try: self.bus.publish(data_topic(self.room,self.type),msg.model_dump_json(),self.qos,False); self.counts['published']+=1
        except Exception: self.counts['errors']+=1
        return msg
    def summary(self):
        return ProducerSummary(experiment_id=self.exp,sensor_id=self.id,generated_count=self.counts['generated'],publish_attempt_count=self.counts['attempted'],published_count=self.counts['published'],simulated_drop_count=self.counts['dropped'],publish_error_count=self.counts['errors'],first_sequence_number=1 if self.seq else None,last_sequence_number=self.seq or None)
