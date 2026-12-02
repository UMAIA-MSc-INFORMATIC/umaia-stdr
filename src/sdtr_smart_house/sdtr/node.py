"""Persistent, remotely configured sensor node; no Pydantic required.

One process per physical node, concurrent sensor threads, MQTT CONFIG/START/STOP.
CONFIG is authoritative; local YAML holds only broker, identity and capabilities.
"""
import argparse,hashlib,random,threading,time,signal
from datetime import datetime,timezone
from .core import Bus,load,now,parse_time,digest,validate_experiment
PERIODIC=('luminosity','temperature','humidity')
class Node:
    def __init__(self,config,bus=None):
        self.local=config;self.node=config['node']['id'];self.bus=bus or Bus(config['mqtt'],self.node+'-agent')
        self.active=None;self.hash=None;self.phase='CONNECTED';self.start=None;self.end=None
        self.lock=threading.RLock();self.stop=threading.Event();self.shutdown=threading.Event();self.workers=[];self.summaries=[]
        self.bus.subscribe('sdtr/control/config',self.on_config)
        self.bus.subscribe('sdtr/control/start',self.on_start)
        self.bus.subscribe('sdtr/control/stop',self.on_stop)
        self.bus.subscribe('sdtr/control/abort',self.on_stop)
        self.status('CONNECTED')
    def status(self,state,detail=None):
        self.phase=state
        self.bus.publish(f'sdtr/nodes/{self.node}/status',dict(schema_version='2.0',experiment_id=self.active['experiment_id'] if self.active else None,node_id=self.node,state=state,configuration_hash=self.hash,timestamp_utc=now(),detail=detail or {}),retain=True,wait=False)
        print(self.node,state,flush=True)
    def on_config(self,topic,msg):
        with self.lock:
            try:
                e=validate_experiment(msg['experiment']);h=digest(e)
                if msg.get('configuration_hash')!=h:raise ValueError('hash mismatch')
                if self.phase in ('RUNNING','DRAINING'):return
                if self.active and self.active['experiment_id']==e['experiment_id'] and self.hash==h and self.phase=='READY':self.status('READY');return
                self.active=e;self.hash=h;self.start=None;self.end=None;self.stop.clear();self.summaries=[]
                self.status('CONFIGURED');self.status('READY',{'sensor_count':len(self.identities(e)),'qos':e['qos']})
            except Exception as ex:self.status('ERROR',{'reason':str(ex)})
    def identities(self,e):
        kind=self.local['node']['kind']
        if kind=='central':return [(f"T1.{i:02d}",typ) for i in range(1,e['room_count']+1) for typ in PERIODIC]
        return [(self.local['node']['room_id'],typ) for typ in self.local['node']['sensors']]
    def on_start(self,topic,msg):
        with self.lock:
            if not self.active or self.phase!='READY' or msg.get('experiment_id')!=self.active['experiment_id'] or msg.get('configuration_hash')!=self.hash:return
            try:
                start=parse_time(msg['start_at_utc']);end=parse_time(msg['stop_at_utc'])
                if start<=datetime.now(timezone.utc) or abs((end-start).total_seconds()-self.active['duration_seconds'])>0.001:raise ValueError('Invalid start window')
                self.start=start;self.end=end
                threading.Thread(target=self.run_experiment,daemon=True).start()
            except Exception as ex:self.status('ERROR',{'reason':str(ex)})
    def on_stop(self,topic,msg):
        with self.lock:
            if self.active and msg.get('experiment_id')==self.active['experiment_id']:self.stop.set()
    def run_experiment(self):
        e=self.active;start=self.start;end=self.end
        mono=time.monotonic();wall=datetime.now(timezone.utc);begin=mono+(start-wall).total_seconds();finish=begin+e['duration_seconds']
        if begin<=mono:self.status('ERROR',{'reason':'START arrived late'});return
        self.status('RUNNING')
        def worker(room,typ):
            spec=e['sensors'][typ];profile=e['profiles'][e['degradation_profile']];sid=f'{room}-{typ}'
            seed=e['random_seed']+int(hashlib.sha256(f'{self.node}:{sid}'.encode()).hexdigest()[:8],16)
            values=random.Random(seed);timing=random.Random(seed+1);degrade=random.Random(seed+2)
            periodic=typ in PERIODIC;value=spec.get('initial');seq=0;due=begin
            counts=dict(generated_count=0,publish_attempt_count=0,published_count=0,simulated_drop_count=0,publish_error_count=0)
            while not self.stop.is_set() and due<finish:
                if self.stop.wait(max(0,due-time.monotonic())):break
                if time.monotonic()>=finish:break
                seq+=1;counts['generated_count']+=1;generated=now()
                if periodic:
                    value=round(max(spec['minimum'],min(spec['maximum'],value+values.uniform(-spec['max_step'],spec['max_step']))),2)
                    due=begin+seq*spec['period_ms']/1000
                else:
                    value=('OPEN' if value!='OPEN' else 'CLOSED') if typ=='door' else ('DETECTED' if value!='DETECTED' else 'CLEARED')
                    due+=timing.randint(spec['event_interval_min_ms'],spec['event_interval_max_ms'])/1000
                delay=max(0,round(profile['base_delay_ms']+degrade.uniform(-profile['jitter_ms'],profile['jitter_ms'])))
                dropped=degrade.random()<profile['loss_probability']
                if delay and self.stop.wait(delay/1000):break
                payload=dict(schema_version='1.0',experiment_id=e['experiment_id'],message_id=f"{e['experiment_id']}:{sid}:{seq:06d}",sequence_number=seq,node_id=self.node,room_id=room,sensor_id=sid,sensor_type=typ,trigger_type='PERIODIC' if periodic else 'EVENT',value=value,unit=spec['unit'],temporal_class='SOFT' if periodic else 'FIRM',deadline_ms=spec['deadline_ms'],configured_qos=e['qos'],degradation_profile=e['degradation_profile'],generated_at_utc=generated,publish_requested_at_utc=now(),simulated_delay_ms=delay,simulated_drop=dropped)
                if dropped:counts['simulated_drop_count']+=1;continue
                counts['publish_attempt_count']+=1
                try:
                    family='telemetry' if periodic else 'events'
                    self.bus.publish(f'sdtr/{family}/{room}/{typ}',payload,qos=e['qos'],retain=False)
                    counts['published_count']+=1
                except Exception as ex:counts['publish_error_count']+=1;print('PUBLISH_ERROR',sid,ex,flush=True)
            summary=dict(schema_version='1.0',experiment_id=e['experiment_id'],sensor_id=sid,first_sequence_number=1 if seq else None,last_sequence_number=seq or None,**counts)
            with self.lock:self.summaries.append(summary)
        self.workers=[threading.Thread(target=worker,args=(room,typ),daemon=True) for room,typ in self.identities(e)]
        for t in self.workers:t.start()
        for t in self.workers:t.join()
        self.status('DRAINING')
        self.bus.publish(f'sdtr/nodes/{self.node}/summary',dict(schema_version='2.0',experiment_id=e['experiment_id'],node_id=self.node,configuration_hash=self.hash,sensors=self.summaries),retain=False)
        self.status('COMPLETED',{'sensor_count':len(self.summaries)})
        # Wait for next CONFIG; do not exit process or require local YAML changes.
    def serve(self):
        try:
            while not self.shutdown.wait(1):pass
        except KeyboardInterrupt:self.shutdown.set();self.stop.set()
        finally:self.bus.close()

def main(argv=None):
    p=argparse.ArgumentParser(description='SDTR persistent dynamically configured node')
    p.add_argument('--config',default='core.yaml');a=p.parse_args(argv)
    config=load(a.config);Node(config).serve()
if __name__=='__main__':main()
