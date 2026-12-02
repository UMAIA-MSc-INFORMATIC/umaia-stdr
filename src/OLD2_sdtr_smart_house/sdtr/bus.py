"""MQTT abstraction supporting real Mosquitto and deterministic in-memory tests."""
from collections import defaultdict
from threading import Event
class InMemoryBus:
    def __init__(self): self.subs=defaultdict(list); self.history=[]
    def subscribe(self,topic,callback,qos=0): self.subs[topic].append(callback)
    def publish(self,topic,payload,qos=0,retain=False):
        self.history.append((topic,payload,qos,retain))
        for pat,cbs in list(self.subs.items()):
            if self._match(pat,topic):
                for cb in cbs: cb(topic,payload)
        return True
    def loop_forever(self): return
    def close(self): return
    @staticmethod
    def _match(pat,topic):
        p=pat.split('/'); t=topic.split('/')
        for i,a in enumerate(p):
            if a=='#': return True
            if i>=len(t) or (a!='+' and a!=t[i]): return False
        return len(p)==len(t)
class MqttBus:
    def __init__(self,cfg,client_id,on_connect_extra=None):
        import paho.mqtt.client as mqtt
        self.mqtt=mqtt; self.connected=Event(); self.callbacks=[]; self.client=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id=client_id,protocol=mqtt.MQTTv5)
        if cfg.get("username"): self.client.username_pw_set(cfg["username"],cfg.get("password"))
        def on_connect(client,userdata,flags,reason_code,properties):
            if reason_code==0:
                self.connected.set()
                for topic,_,qos in self.callbacks: client.subscribe(topic,qos)
                if on_connect_extra: on_connect_extra()
            else: self.error=RuntimeError(f"MQTT rejected connection: {reason_code}"); self.connected.set()
        def on_message(client,userdata,msg):
            text=msg.payload.decode("utf-8")
            for pat,cb,qos in self.callbacks:
                if mqtt.topic_matches_sub(pat,msg.topic): cb(msg.topic,text)
        self.client.on_connect=on_connect; self.client.on_message=on_message; self.error=None
        self.client.connect(cfg["host"],int(cfg["port"]),int(cfg.get("keepalive_seconds",30))); self.client.loop_start()
        if not self.connected.wait(10): raise TimeoutError("MQTT connection timeout")
        if self.error: raise self.error
    def subscribe(self,topic,callback,qos=0): self.callbacks.append((topic,callback,qos)); self.client.subscribe(topic,qos)
    def publish(self,topic,payload,qos=0,retain=False):
        info=self.client.publish(topic,payload,qos=qos,retain=retain); info.wait_for_publish(10)
        if info.rc!=0: raise RuntimeError(f"MQTT publish rc={info.rc}")
        return True
    def loop_forever(self):
        from time import sleep
        try:
            while True: sleep(1)
        except KeyboardInterrupt: pass
    def close(self): self.client.disconnect(); self.client.loop_stop()
def make_bus(config,client_id,on_connect_extra=None):
    return InMemoryBus() if config["mqtt"]["mode"]=="inmemory" else MqttBus(config["mqtt_effective"],client_id,on_connect_extra)
