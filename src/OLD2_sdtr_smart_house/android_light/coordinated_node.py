#!/usr/bin/env python3
"""Coordinator-driven node for Windows central, kitchen and Android/Termux.

Python stdlib + paho-mqtt + PyYAML. No Pydantic on remote devices.
Run before Coordinator. Does not publish until validated CONFIG and future START.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
import random
import signal
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
import yaml
import paho.mqtt.client as mqtt

CONFIG='sdtr/control/config'; START='sdtr/control/start'; STOP='sdtr/control/stop'; ABORT='sdtr/control/abort'

def utc(): return datetime.now(timezone.utc).isoformat()
def common_fields(e,duration):
    return dict(experiment_id=str(e['experiment_id']),mode=str(e['mode']),qos=int(e['qos']),
        degradation_profile=str(e['degradation_profile']),random_seed=int(e['random_seed']),duration_seconds=int(duration))
def fingerprint(fields):
    return hashlib.sha256(json.dumps(fields,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def from_utc(value):
    dt=datetime.fromisoformat(value.replace('Z','+00:00'))
    if dt.tzinfo is None: raise ValueError('UTC offset required')
    return dt.astimezone(timezone.utc)

def node_setup(c,role):
    e=c['experiment']; sensors=c['sensors']
    if role=='central':
        n=c['central']; node=n['node_id']; prefix=n['room_prefix']; rooms=int(e['room_count'])
        identities=[(f'{prefix}.{i:02d}',typ) for i in range(1,rooms+1) for typ in ('luminosity','temperature','humidity')]
        duration=int(e['duration_seconds'])
    else:
        n=c['node']; node=n['node_id']; identities=[(n['room_id'],typ) for typ in n['sensors']]
        duration=int(c['runtime']['duration_seconds'])
    for _,typ in identities:
        if typ not in sensors: raise ValueError(f'Missing sensors.{typ}')
    if e['mode']=='CORE' and (int(e['qos']) not in (0,1) or e['degradation_profile']!='ByPass'):
        raise ValueError('CORE permits QoS 0/1 and ByPass only')
    return node,identities,duration

def main(argv=None):
    p=argparse.ArgumentParser(description='SDTR coordinated MQTT node')
    p.add_argument('--config',default='core.yaml'); p.add_argument('--role',choices=['central','light'],default='light')
    args=p.parse_args(argv)
    c=yaml.safe_load(Path(args.config).read_text(encoding='utf-8'))
    node,identities,duration=node_setup(c,args.role)
    e=c['experiment']; m=c['mqtt']; password=os.getenv(m.get('password_env','SDTR_MQTT_PASSWORD'))
    if not password: raise SystemExit('Set SDTR_MQTT_PASSWORD')
    expected=fingerprint(common_fields(e,duration)); experiment=e['experiment_id']
    configured=threading.Event(); start_event=threading.Event(); stop_event=threading.Event(); connected=threading.Event()
    guard=threading.Lock(); start_command={}; summaries=[]; failures=[]; state={'value':'CONNECTED'}
    client=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id=f'{node}-coordinated',protocol=mqtt.MQTTv5)
    client.username_pw_set(m['username'],password)
    def publish(topic,payload,qos=1,retain=False,wait=True):
        info=client.publish(topic,json.dumps(payload,separators=(',',':')),qos=qos,retain=retain)
        if wait: info.wait_for_publish(timeout=10)
        if info.rc: raise RuntimeError(f'MQTT publish rc={info.rc}')
    def status(value,detail=None):
        state['value']=value
        publish(f'sdtr/nodes/{node}/status',dict(schema_version='1.0',experiment_id=experiment,
                node_id=node,state=value,configuration_hash=expected,timestamp_utc=utc(),detail=detail or {}),retain=True,wait=False)
        print(f'NODE_{value} node={node}',flush=True)
    def on_connect(client_,userdata,flags,reason_code,properties):
        if reason_code!=0:
            failures.append(str(reason_code)); connected.set(); return
        for topic in (CONFIG,START,STOP,ABORT): client_.subscribe(topic,qos=1)
        connected.set()
    def on_message(client_,userdata,message):
        try: msg=json.loads(message.payload.decode('utf-8'))
        except (ValueError,UnicodeDecodeError): return
        if msg.get('experiment_id')!=experiment: return
        topic=message.topic
        if topic==CONFIG:
            if msg.get('configuration_hash')!=expected or msg.get('common')!=common_fields(e,duration):
                status('ERROR',{'reason':'CONFIGURATION_MISMATCH'}); stop_event.set(); return
            if not configured.is_set():
                configured.set(); status('CONFIGURED'); status('READY',{'sensor_count':len(identities),'qos':e['qos']})
        elif topic==START:
            if not configured.is_set() or msg.get('configuration_hash')!=expected: return
            try:
                start=from_utc(msg['start_at_utc']); end=from_utc(msg['stop_at_utc'])
                if end<=start or start<=datetime.now(timezone.utc): raise ValueError('stale START')
                if abs((end-start).total_seconds()-duration)>0.001: raise ValueError('duration mismatch')
            except (KeyError,ValueError):
                status('ERROR',{'reason':'INVALID_START'}); stop_event.set(); return
            with guard: start_command.update(start=start,stop=end)
            start_event.set()
        elif topic in (STOP,ABORT):
            print('STOP_REQUESTED reason='+('ABORT' if topic==ABORT else 'MQTT_STOP'),flush=True)
            stop_event.set()
    client.on_connect=on_connect; client.on_message=on_message
    signal.signal(signal.SIGINT,lambda *_:stop_event.set())
    client.connect(m['host'],int(m['port']),int(m.get('keepalive_seconds',30))); client.loop_start()
    try:
        if not connected.wait(10) or failures: raise RuntimeError(f'MQTT connection failed: {failures}')
        print(f'WAITING_CONFIG node={node} sensors={len(identities)} hash={expected[:12]}',flush=True)
        while not start_event.is_set() and not stop_event.wait(0.2): pass
        if stop_event.is_set(): return 2
        with guard: begin=start_command['start']; end=start_command['stop']
        # Anchor wall UTC to monotonic clock once to avoid wall-clock jumps during pacing.
        mono_now=time.monotonic(); wall_now=datetime.now(timezone.utc)
        mono_start=mono_now+(begin-wall_now).total_seconds(); mono_end=mono_start+duration
        if mono_start<=mono_now: raise RuntimeError('START arrived too late')
        status('RUNNING',{'start_at_utc':begin.isoformat(),'stop_at_utc':end.isoformat()})
        def worker(room,typ):
            spec=c['sensors'][typ]; profile=c['degradation_profiles'][e['degradation_profile']]
            sid=f'{room}-{typ}'; seed=int(e['random_seed'])+int(hashlib.sha256(f'{node}:{sid}'.encode()).hexdigest()[:8],16)
            values=random.Random(seed); timing=random.Random(seed+1); degrade=random.Random(seed+2)
            periodic=typ in ('luminosity','temperature','humidity'); value=spec.get('initial'); sequence=0
            counters=dict(generated_count=0,publish_attempt_count=0,published_count=0,simulated_drop_count=0,publish_error_count=0)
            due=mono_start
            while not stop_event.is_set() and due<mono_end:
                wait=due-time.monotonic()
                if wait>0 and stop_event.wait(wait): break
                if stop_event.is_set() or time.monotonic()>=mono_end: break
                sequence+=1; counters['generated_count']+=1; generated=utc()
                if periodic:
                    value=round(min(spec['maximum'],max(spec['minimum'],value+values.uniform(-spec['max_step'],spec['max_step']))),2)
                    due=mono_start+sequence*spec['period_ms']/1000
                else:
                    value=('OPEN' if value!='OPEN' else 'CLOSED') if typ=='door' else ('DETECTED' if value!='DETECTED' else 'CLEARED')
                    due+=timing.randint(spec['event_interval_min_ms'],spec['event_interval_max_ms'])/1000
                delay=max(0,round(profile['base_delay_ms']+degrade.uniform(-profile['jitter_ms'],profile['jitter_ms'])))
                drop=degrade.random()<profile['loss_probability']
                if delay and stop_event.wait(delay/1000): break
                payload=dict(schema_version='1.0',experiment_id=experiment,message_id=f'{experiment}:{sid}:{sequence:06d}',
                    sequence_number=sequence,node_id=node,room_id=room,sensor_id=sid,sensor_type=typ,
                    trigger_type='PERIODIC' if periodic else 'EVENT',value=value,unit=spec['unit'],
                    temporal_class='SOFT' if periodic else 'FIRM',deadline_ms=spec['deadline_ms'],
                    configured_qos=int(e['qos']),degradation_profile=e['degradation_profile'],
                    generated_at_utc=generated,publish_requested_at_utc=utc(),simulated_delay_ms=delay,simulated_drop=drop)
                if drop: counters['simulated_drop_count']+=1; continue
                counters['publish_attempt_count']+=1
                try:
                    family='telemetry' if periodic else 'events'
                    publish(f'sdtr/{family}/{room}/{typ}',payload,qos=int(e['qos']),retain=False)
                    counters['published_count']+=1
                except Exception as ex:
                    counters['publish_error_count']+=1; print(f'PUBLISH_ERROR sensor={sid} {ex}',flush=True)
            with guard:
                summaries.append(dict(schema_version='1.0',experiment_id=experiment,sensor_id=sid,
                    first_sequence_number=1 if sequence else None,last_sequence_number=sequence or None,**counters))
        workers=[threading.Thread(target=worker,args=item,daemon=True) for item in identities]
        for t in workers: t.start()
        for t in workers: t.join()
        status('DRAINING')
        publish(f'sdtr/nodes/{node}/summary',dict(schema_version='1.0',experiment_id=experiment,
            configuration_hash=expected,node_id=node,sensors=summaries),qos=1,retain=False)
        status('COMPLETED',{'sensor_count':len(summaries)})
        print(f'NODE_STOPPED node={node} summaries={len(summaries)}',flush=True)
        return 0
    except Exception as ex:
        print(f'NODE_ERROR {type(ex).__name__}: {ex}',flush=True)
        try: status('ERROR',{'reason':str(ex)})
        except Exception: pass
        return 1
    finally:
        client.disconnect(); client.loop_stop()
if __name__=='__main__': raise SystemExit(main())
