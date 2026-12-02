import sys,types
paho=types.ModuleType("paho");pm=types.ModuleType("paho.mqtt");pc=types.ModuleType("paho.mqtt.client");paho.mqtt=pm;pm.client=pc;sys.modules.setdefault("paho",paho);sys.modules.setdefault("paho.mqtt",pm);sys.modules.setdefault("paho.mqtt.client",pc)
import copy,threading,time,sqlite3
from pathlib import Path
from sdtr.core import load,digest,validate_experiment
from sdtr.node import Node
from sdtr.coordinator import Coordinator
from sdtr.storage import Repository
class FakeBus:
    def __init__(self):self.subs=[];self.history=[];self.lock=threading.RLock()
    def subscribe(self,t,cb,qos=1):self.subs.append((t,cb))
    def publish(self,topic,payload,qos=1,retain=False,wait=True):
        self.history.append((topic,payload,qos,retain))
        for pat,cb in list(self.subs):
            p=pat.split('/');t=topic.split('/')
            if len(p)==len(t) and all(a==b or a=='+' for a,b in zip(p,t)):cb(topic,payload)
    def close(self):pass

def config():return load('config/core.yaml')
def test_core_rules():
    e=config()['experiment'];validate_experiment(e)
    bad=copy.deepcopy(e);bad['qos']=2
    try:validate_experiment(bad);assert False
    except ValueError:pass

def test_two_experiments_without_yaml_changes(tmp_path):
    c=config();b=FakeBus();r=Repository(str(tmp_path/'x.sqlite'))
    central=load('config/node_central.yaml');kitchen=load('kitchen_light/core.yaml');android=load('android_light/core.yaml')
    nodes=[Node(x,b) for x in (central,kitchen,android)]
    coord=Coordinator(b,r)
    for idx,qos in enumerate((0,1)):
        e=copy.deepcopy(c['experiment']);e.update(experiment_id=f'TEST-{idx}',qos=qos,duration_seconds=2,start_delay_seconds=1,drain_seconds=0)
        coord.run(e)
        assert coord.state=='COMPLETED',coord.log
        assert len(r.producer_summaries(e['experiment_id']))==11
        assert all(n.active['qos']==qos for n in nodes)
    r.close()
