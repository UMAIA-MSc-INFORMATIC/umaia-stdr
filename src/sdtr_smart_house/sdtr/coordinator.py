"""Coordinator orchestrates multiple experiments without restarting nodes."""
import queue,time,threading
from datetime import datetime,timezone,timedelta
from .core import digest,now,validate_experiment
class Coordinator:
    def __init__(self,bus,repository):
        self.bus=bus;self.repo=repository;self.events=queue.Queue()
        bus.subscribe('sdtr/nodes/+/status',lambda t,m:self.events.put((t,m)))
        bus.subscribe('sdtr/nodes/+/summary',lambda t,m:self.events.put((t,m)))
        self.state='IDLE';self.current=None;self.log=[];self.lock=threading.Lock()
    def record(self,text):
        self.log.append({'at':now(),'message':text});self.log=self.log[-200:];print(text,flush=True)
    def run(self,experiment):
        e=validate_experiment(experiment);self.current=e;self.state='PREPARING';h=digest(e);required=set(e['required_nodes'])
        while not self.events.empty():
            try:self.events.get_nowait()
            except queue.Empty:break
        self.bus.publish('sdtr/control/config',dict(schema_version='2.0',experiment_id=e['experiment_id'],experiment=e,configuration_hash=h),retain=True)
        self.record('CONFIG_PUBLISHED '+e['experiment_id']);ready=set();deadline=time.monotonic()+60
        while time.monotonic()<deadline and ready!=required:
            try:topic,msg=self.events.get(timeout=.3)
            except queue.Empty:continue
            if msg.get('experiment_id')!=e['experiment_id'] or msg.get('node_id') not in required:continue
            if msg.get('state')=='ERROR':self.state='FAILED';self.record('NODE_ERROR '+msg['node_id']);return
            if msg.get('state')=='READY' and msg.get('configuration_hash')==h:ready.add(msg['node_id']);self.record('READY '+msg['node_id'])
        if ready!=required:self.state='FAILED';self.record('READY_TIMEOUT '+str(sorted(required-ready)));return
        start=datetime.now(timezone.utc)+timedelta(seconds=e['start_delay_seconds']);stop=start+timedelta(seconds=e['duration_seconds'])
        self.bus.publish('sdtr/control/start',dict(schema_version='2.0',experiment_id=e['experiment_id'],configuration_hash=h,start_at_utc=start.isoformat(),stop_at_utc=stop.isoformat()),retain=False)
        self.state='RUNNING';self.record('START_SCHEDULED '+start.isoformat())
        completed=set();summaries={};limit=time.monotonic()+e['start_delay_seconds']+e['duration_seconds']+e['drain_seconds']+20
        while time.monotonic()<limit:
            try:topic,msg=self.events.get(timeout=.3)
            except queue.Empty:continue
            if msg.get('experiment_id')!=e['experiment_id'] or msg.get('node_id') not in required:continue
            if topic.endswith('/summary') and msg.get('configuration_hash')==h:
                for item in msg.get('sensors',[]):
                    if item.get('experiment_id')==e['experiment_id']:summaries[item['sensor_id']]=item
            elif msg.get('state')=='COMPLETED':completed.add(msg['node_id']);self.record('COMPLETED '+msg['node_id'])
            elif msg.get('state')=='ERROR':self.state='FAILED';self.record('NODE_ERROR '+msg['node_id']);return
            if completed==required and datetime.now(timezone.utc)>=stop+timedelta(seconds=e['drain_seconds']):break
        expected=(e['room_count']*3 if 'windows-central' in required else 0)+(3 if 'windows-kitchen' in required else 0)+(5 if 'android-room' in required else 0)
        if completed!=required or len(summaries)!=expected:
            self.state='FAILED';self.record(f'INCOMPLETE nodes={len(completed)}/{len(required)} summaries={len(summaries)}/{expected}');return
        self.repo.save_producer_summaries(list(summaries.values()));self.state='COMPLETED';self.record(f'EXPERIMENT_COMPLETED summaries={len(summaries)}')
    def abort(self):
        if self.current:
            self.bus.publish('sdtr/control/abort',{'experiment_id':self.current['experiment_id']},retain=False)
            self.record('ABORT_SENT')
