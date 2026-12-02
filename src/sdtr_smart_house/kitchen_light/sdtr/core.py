"""Shared contracts, MQTT transport and configuration for SDTR 2.0."""
import os,json,hashlib,threading,time
from datetime import datetime,timezone
from pathlib import Path
import yaml
import paho.mqtt.client as mqtt

def now(): return datetime.now(timezone.utc).isoformat()
def parse_time(s): return datetime.fromisoformat(s.replace('Z','+00:00'))
def canonical(obj): return json.dumps(obj,sort_keys=True,separators=(',',':'))
def digest(obj): return hashlib.sha256(canonical(obj).encode()).hexdigest()
def load(path):
    data=yaml.safe_load(Path(path).read_text(encoding='utf-8'))
    if not isinstance(data,dict): raise ValueError('Invalid YAML')
    return data
def validate_experiment(e):
    required=('experiment_id','mode','qos','room_count','duration_seconds','drain_seconds','start_delay_seconds','random_seed','degradation_profile','required_nodes','sensors','profiles')
    for k in required:
        if k not in e: raise ValueError('Missing experiment field: '+k)
    if e['mode'] not in ('CORE','COMPLEMENTARY'): raise ValueError('Invalid mode')
    if e['qos'] not in (0,1,2): raise ValueError('Invalid QoS')
    if e['mode']=='CORE' and (e['qos']==2 or e['degradation_profile']!='ByPass'): raise ValueError('CORE allows QoS 0/1 and ByPass only')
    if e['degradation_profile'] not in e['profiles']: raise ValueError('Missing degradation profile')
    if not 1<=e['room_count']<=100: raise ValueError('Invalid room count')
    if not 1<=e['duration_seconds']<=86400: raise ValueError('Invalid duration')
    if not 1<=e['start_delay_seconds']<=300: raise ValueError('Invalid start delay')
    if not 0<=e['drain_seconds']<=300: raise ValueError('Invalid drain')
    if not e['required_nodes'] or len(e['required_nodes'])!=len(set(e['required_nodes'])): raise ValueError('Invalid required nodes')
    for typ in ('luminosity','temperature','humidity','door','presence'):
        if typ not in e['sensors']: raise ValueError('Missing sensor '+typ)
    return e
class Bus:
    def __init__(self,config,client_id):
        self.callbacks=[]; self.connected=threading.Event(); self.error=None
        self.client=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id=client_id,protocol=mqtt.MQTTv5)
        user=config.get('username'); pw=os.getenv(config.get('password_env','SDTR_MQTT_PASSWORD'))
        if user and not pw: raise ValueError('Set '+config.get('password_env','SDTR_MQTT_PASSWORD'))
        if user:self.client.username_pw_set(user,pw)
        def on_connect(c,u,f,rc,p):
            if rc!=0:self.error=RuntimeError(str(rc))
            else:
                for topic,qos,cb in self.callbacks:c.subscribe(topic,qos)
            self.connected.set()
        def on_message(c,u,msg):
            try: payload=json.loads(msg.payload.decode('utf-8'))
            except (UnicodeDecodeError,ValueError):return
            for topic,qos,cb in list(self.callbacks):
                if mqtt.topic_matches_sub(topic,msg.topic):
                    try:cb(msg.topic,payload)
                    except Exception as ex:print('CALLBACK_ERROR',type(ex).__name__,ex,flush=True)
        self.client.on_connect=on_connect;self.client.on_message=on_message
        self.client.connect(config['host'],int(config['port']),int(config.get('keepalive_seconds',30)))
        self.client.loop_start()
        if not self.connected.wait(10):raise TimeoutError('MQTT connect timeout')
        if self.error:raise self.error
    def subscribe(self,topic,cb,qos=1):
        self.callbacks.append((topic,qos,cb));self.client.subscribe(topic,qos)
    def publish(self,topic,payload,qos=1,retain=False,wait=True):
        info=self.client.publish(topic,canonical(payload),qos=qos,retain=retain)
        if wait:info.wait_for_publish(timeout=10)
        if info.rc!=0:raise RuntimeError('MQTT publish failed: '+str(info.rc))
    def close(self):self.client.disconnect();self.client.loop_stop()
