"""Transport abstraction plus deterministic in-memory broker for tests."""
from collections import defaultdict
class InMemoryBus:
    def __init__(self): self.subs=defaultdict(list); self.history=[]
    def subscribe(self,topic,callback): self.subs[topic].append(callback)
    def publish(self,topic,payload,qos=0,retain=False):
        self.history.append((topic,payload,qos,retain))
        for pattern,cbs in list(self.subs.items()):
            if self._match(pattern,topic):
                for cb in cbs: cb(topic,payload)
        return True
    @staticmethod
    def _match(pattern,topic):
        p=pattern.split('/'); t=topic.split('/')
        if len(p)!=len(t) and '#' not in p: return False
        return all(a in ('+', '#') or a==b for a,b in zip(p,t))
class PahoBus:
    def __init__(self,host,port=1883,client_id="sdtr-client"):
        import paho.mqtt.client as mqtt
        self.client=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id=client_id,protocol=mqtt.MQTTv5); self.client.connect(host,port,30); self.client.loop_start()
    def publish(self,topic,payload,qos=0,retain=False): return self.client.publish(topic,payload,qos=qos,retain=retain).wait_for_publish()
