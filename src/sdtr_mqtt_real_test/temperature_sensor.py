#!/usr/bin/env python3
"""Publish validated temperature telemetry to the SDTR Mosquitto broker.

Configuration precedence: CLI > environment > config.yaml.
The password is never printed. CORE use: QoS 0/1 and ByPass only.
"""
from __future__ import annotations
import argparse, json, os, random, time
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from typing import Literal
import yaml
import paho.mqtt.client as mqtt
from pydantic import BaseModel, ConfigDict, Field

class SensorMessage(BaseModel):
    model_config=ConfigDict(extra='forbid')
    schema_version:Literal['1.0']='1.0'; experiment_id:str; message_id:str
    sequence_number:int=Field(ge=1); node_id:str; room_id:str; sensor_id:str
    sensor_type:Literal['temperature']='temperature'; trigger_type:Literal['PERIODIC']='PERIODIC'
    value:float; unit:Literal['C']='C'; temporal_class:Literal['SOFT']='SOFT'
    deadline_ms:Literal[1000]=1000; configured_qos:int=Field(ge=0,le=2)
    degradation_profile:Literal['ByPass','Medium_Signal','Poor_Signal']='ByPass'
    generated_at_utc:datetime; publish_requested_at_utc:datetime
    simulated_delay_ms:int=Field(ge=0,default=0); simulated_drop:bool=False

def nested(config,*keys,default=None):
    value=config
    for key in keys: value=value.get(key,{})
    return default if value=={} else value

def main():
    p=argparse.ArgumentParser(description='SDTR authenticated MQTT temperature sensor')
    p.add_argument('--config',default='config.yaml'); p.add_argument('--broker-host'); p.add_argument('--broker-port',type=int)
    p.add_argument('--username'); p.add_argument('--password'); p.add_argument('--node-id'); p.add_argument('--room-id'); p.add_argument('--experiment-id')
    p.add_argument('--qos',type=int,choices=[0,1,2]); p.add_argument('--count',type=int); p.add_argument('--period',type=float); p.add_argument('--seed',type=int)
    a=p.parse_args(); cfg=yaml.safe_load(Path(a.config).read_text(encoding='utf-8'))
    host=a.broker_host or os.getenv('SDTR_MQTT_HOST') or nested(cfg,'mqtt','host')
    port=a.broker_port or int(os.getenv('SDTR_MQTT_PORT',nested(cfg,'mqtt','port',default=1883)))
    username=a.username or os.getenv('SDTR_MQTT_USERNAME') or nested(cfg,'mqtt','username')
    password=a.password or os.getenv('SDTR_MQTT_PASSWORD') or nested(cfg,'mqtt','password')
    node=a.node_id or nested(cfg,'sensor','node_id'); room=a.room_id or nested(cfg,'sensor','room_id'); exp=a.experiment_id or nested(cfg,'sensor','experiment_id')
    qos=a.qos if a.qos is not None else int(nested(cfg,'sensor','qos',default=0)); count=a.count if a.count is not None else int(nested(cfg,'sensor','count',default=10)); period=a.period or float(nested(cfg,'sensor','period_seconds',default=2)); seed=a.seed or int(nested(cfg,'sensor','seed',default=52162))
    if not all([host,username,password,node,room,exp]): raise SystemExit('Missing configuration. Set broker, username, password, node, room and experiment.')
    if qos not in (0,1): raise SystemExit('CORE permits only QoS 0 or 1.')
    client_id=f'{node}-{room}-temperature'; connected=Event(); connection_error=[]
    client=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id=client_id,protocol=mqtt.MQTTv5)
    client.username_pw_set(username,password)
    def on_connect(client,userdata,flags,reason_code,properties):
        if reason_code==0: connected.set()
        else: connection_error.append(str(reason_code)); connected.set()
    client.on_connect=on_connect
    print(f'Connecting broker={host}:{port} client_id={client_id} username={username}...')
    client.connect(host,port,int(nested(cfg,'mqtt','keepalive_seconds',default=30))); client.loop_start()
    if not connected.wait(10): raise SystemExit('Connection timeout after 10 seconds.')
    if connection_error: raise SystemExit(f'MQTT rejected connection: {connection_error[0]}')
    topic=f'sdtr/telemetry/{room}/temperature'; rng=random.Random(seed); value=21.0
    print(f'CONNECTED topic={topic} qos={qos} count={count}')
    try:
        for seq in range(1,count+1):
            value=round(min(30,max(15,value+rng.uniform(-0.3,0.3))),2); now=datetime.now(timezone.utc)
            message=SensorMessage(experiment_id=exp,message_id=f'{exp}:{room}-temperature:{seq:06d}',sequence_number=seq,node_id=node,room_id=room,sensor_id=f'{room}-temperature',value=value,configured_qos=qos,degradation_profile='ByPass',generated_at_utc=now,publish_requested_at_utc=datetime.now(timezone.utc))
            payload=message.model_dump_json(); info=client.publish(topic,payload,qos=qos,retain=False); info.wait_for_publish(timeout=10)
            if info.rc!=mqtt.MQTT_ERR_SUCCESS: raise RuntimeError(f'publish rc={info.rc}')
            print(f'PUBLISHED seq={seq:06d} value={value} C bytes={len(payload)}')
            if seq<count: time.sleep(period)
    finally:
        client.disconnect(); client.loop_stop()
    print(json.dumps({'status':'COMPLETED','published':count,'topic':topic,'qos':qos}))
if __name__=='__main__': main()
