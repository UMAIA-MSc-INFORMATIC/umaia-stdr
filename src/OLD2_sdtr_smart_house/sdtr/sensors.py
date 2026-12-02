"""Config-driven sensor implementation for periodic and event sensors."""
from datetime import datetime,timezone
import random,time
from .contracts import SensorMessage,ProducerSummary
from .topics import data
class Sensor:
    def __init__(self,bus,cfg,node,room,typ,experiment,qos,seed,degrader):
        self.bus=bus; self.cfg=cfg["sensors"][typ]; self.node=node; self.room=room; self.typ=typ; self.id=f"{room}-{typ}"; self.exp=experiment; self.qos=qos; self.rng=random.Random(seed); self.degrader=degrader; self.seq=0; self.value=self.cfg.get("initial"); self.c={"generated":0,"attempted":0,"published":0,"dropped":0,"errors":0}
    @property
    def periodic(self): return self.typ in ("luminosity","temperature","humidity")
    def next_interval(self):
        if self.periodic: return self.cfg["period_ms"]/1000
        return self.rng.randint(self.cfg["event_interval_min_ms"],self.cfg["event_interval_max_ms"])/1000
    def next_value(self):
        if self.periodic:
            self.value=min(self.cfg["maximum"],max(self.cfg["minimum"],self.value+self.rng.uniform(-self.cfg["max_step"],self.cfg["max_step"])))
            return round(self.value,2)
        if self.typ=="door": self.value="OPEN" if self.value!="OPEN" else "CLOSED"
        else: self.value="DETECTED" if self.value!="DETECTED" else "CLEARED"
        return self.value
    def emit(self,sleep_degradation=True):
        self.seq+=1; self.c["generated"]+=1; generated=datetime.now(timezone.utc); delay,dropped=self.degrader.apply(sleep_degradation); value=self.next_value(); requested=datetime.now(timezone.utc)
        msg=SensorMessage(experiment_id=self.exp,message_id=f"{self.exp}:{self.id}:{self.seq:06d}",sequence_number=self.seq,node_id=self.node,room_id=self.room,sensor_id=self.id,sensor_type=self.typ,trigger_type="PERIODIC" if self.periodic else "EVENT",value=value,unit=self.cfg["unit"],temporal_class="SOFT" if self.periodic else "FIRM",deadline_ms=self.cfg["deadline_ms"],configured_qos=self.qos,degradation_profile=self.degrader.name,generated_at_utc=generated,publish_requested_at_utc=requested,simulated_delay_ms=delay,simulated_drop=dropped)
        if dropped: self.c["dropped"]+=1; return msg
        self.c["attempted"]+=1
        try: self.bus.publish(data(self.room,self.typ),msg.model_dump_json(),self.qos,False); self.c["published"]+=1
        except Exception: self.c["errors"]+=1; raise
        return msg
    def summary(self):
        return ProducerSummary(experiment_id=self.exp,sensor_id=self.id,generated_count=self.c["generated"],publish_attempt_count=self.c["attempted"],published_count=self.c["published"],simulated_drop_count=self.c["dropped"],publish_error_count=self.c["errors"],first_sequence_number=1 if self.seq else None,last_sequence_number=self.seq or None)
