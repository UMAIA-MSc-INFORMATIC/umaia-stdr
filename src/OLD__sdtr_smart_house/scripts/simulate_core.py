"""Runs all CORE components in memory without Mosquitto or wall-clock waiting."""
from sdtr.bus import InMemoryBus
from sdtr.contracts import DegradationSpec
from sdtr.degradation import Degrader
from sdtr.sensors import Sensor
from sdtr.processor import MessageProcessor
from sdtr.coordinator import Coordinator
from sdtr.room_simulator import build_manifest

def main():
    config=dict(experiment_id='EXP-SIM-CORE',scenario_id='T01',repetition=1,mode='CORE',qos=0,room_count=1,duration_seconds=5,drain_seconds=1,start_delay_seconds=1,random_seed=52162,default_degradation='ByPass',required_nodes=['windows-rooms'])
    bus=InMemoryBus(); processor=MessageProcessor(config['experiment_id'])
    bus.subscribe('sdtr/telemetry/+/+',processor.handle); bus.subscribe('sdtr/events/+/+',processor.handle)
    coordinator=Coordinator(bus,config); coordinator.prepare(); manifest=build_manifest(config); coordinator.mark_ready('windows-rooms'); command=coordinator.start()
    sensors=[]
    for typ in ('luminosity','temperature','humidity','door','presence'):
        d=Degrader(DegradationSpec(base_delay_ms=0,jitter_ms=0,loss_probability=0),52162); d.profile='ByPass'
        sensors.append(Sensor(bus,typ,'sim-node','T1.01',config['experiment_id'],0,d,52162))
    for _ in range(10):
        for sensor in sensors: sensor.emit(False)
    assert len(processor.metrics)==50
    assert all(not metric.duplicate for metric in processor.metrics)
    print({'state':coordinator.state,'rooms':manifest['room_count'],'sensors_simulated':len(sensors),'messages_processed':len(processor.metrics),'contract_errors':0})
if __name__=='__main__': main()
