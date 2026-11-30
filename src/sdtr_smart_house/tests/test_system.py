from datetime import datetime,timezone
import tempfile
import pytest
from pydantic import ValidationError
from sdtr.contracts import ExperimentConfig,SensorMessage,DegradationSpec
from sdtr.bus import InMemoryBus
from sdtr.degradation import Degrader
from sdtr.sensors import Sensor
from sdtr.processor import MessageProcessor
from sdtr.coordinator import Coordinator
from sdtr.room_simulator import build_manifest

def cfg(**changes):
 d=dict(experiment_id='EXP-Q0-R1-REP01',scenario_id='T01',repetition=1,mode='CORE',qos=0,room_count=1,duration_seconds=300,drain_seconds=10,start_delay_seconds=10,random_seed=52162,default_degradation='ByPass',required_nodes=['windows-rooms']); d.update(changes); return d

def degrader(profile='ByPass',seed=1):
 specs={'ByPass':(0,0,0),'Medium_Signal':(40,20,.01),'Poor_Signal':(150,100,.05)}; d=Degrader(DegradationSpec(base_delay_ms=specs[profile][0],jitter_ms=specs[profile][1],loss_probability=specs[profile][2]),seed); d.profile=profile; return d

def test_core_contract_rejects_qos2_and_degradation():
 with pytest.raises(ValidationError): ExperimentConfig(**cfg(qos=2))
 with pytest.raises(ValidationError): ExperimentConfig(**cfg(default_degradation='Poor_Signal'))
 assert ExperimentConfig(**cfg(qos=1)).qos==1

def test_manifest_counts_and_names():
 m=build_manifest(cfg(room_count=20)); assert m['sensor_count']==60; assert m['rooms'][0]['room_id']=='T1.01'; assert m['rooms'][-1]['room_id']=='T1.20'

def test_five_sensor_contracts_and_processor():
 bus=InMemoryBus(); p=MessageProcessor('EXP'); bus.subscribe('sdtr/telemetry/+/+',p.handle); bus.subscribe('sdtr/events/+/+',p.handle)
 expected={'luminosity':('SOFT',800),'temperature':('SOFT',1000),'humidity':('SOFT',2000),'door':('FIRM',500),'presence':('FIRM',500)}
 for typ,(cl,deadline) in expected.items():
  s=Sensor(bus,typ,'node','T1.01','EXP',1,degrader(),7); msg=s.emit(False); assert msg.temporal_class==cl and msg.deadline_ms==deadline and s.summary().published_count==1
 assert len(p.metrics)==5 and all(not x.duplicate for x in p.metrics)

def test_duplicate_idempotency():
 bus=InMemoryBus(); p=MessageProcessor('EXP'); bus.subscribe('sdtr/telemetry/+/+',p.handle); s=Sensor(bus,'temperature','node','T1.01','EXP',1,degrader(),7); m=s.emit(); bus.publish('sdtr/telemetry/T1.01/temperature',m.model_dump_json(),1,False); assert p.metrics[-1].duplicate and not p.metrics[-1].operationally_accepted

def test_coordinator_requires_ready_and_future_start():
 bus=InMemoryBus(); c=Coordinator(bus,cfg()); c.prepare()
 with pytest.raises(RuntimeError): c.start()
 c.mark_ready('windows-rooms'); cmd=c.start(datetime(2026,1,1,tzinfo=timezone.utc)); assert (cmd.stop_at_utc-cmd.start_at_utc).total_seconds()==300; assert bus.history[-1][2]==1 and not bus.history[-1][3]

def test_deterministic_degradation():
 a=degrader('Medium_Signal',99); b=degrader('Medium_Signal',99); assert [a.apply(False) for _ in range(5)]==[b.apply(False) for _ in range(5)]

def test_foreign_experiment_rejected():
 bus=InMemoryBus(); p=MessageProcessor('EXP-A'); bus.subscribe('sdtr/telemetry/+/+',p.handle); Sensor(bus,'temperature','n','T1.01','EXP-B',0,degrader(),1).emit(); assert p.rejected==1 and not p.metrics
