"""Thread-safe asynchronous SQLite metrics persistence."""
import sqlite3,queue,threading,time
class Repository:
    def __init__(self,path):
        self.path=path; self.db=sqlite3.connect(path,check_same_thread=False)
        self.db.execute("""CREATE TABLE IF NOT EXISTS metrics(id INTEGER PRIMARY KEY AUTOINCREMENT,experiment_id TEXT NOT NULL,message_id TEXT NOT NULL,node_id TEXT,room_id TEXT,sensor_id TEXT,sensor_type TEXT,sequence_number INTEGER,generated_at_utc TEXT,received_at_utc TEXT,processed_at_utc TEXT,latency_ms REAL,deadline_ms INTEGER,deadline_met INTEGER,duplicate INTEGER,operationally_accepted INTEGER,configured_qos INTEGER,degradation_profile TEXT,clock_anomaly INTEGER,UNIQUE(experiment_id,message_id,duplicate))""")
        self.db.execute("CREATE INDEX IF NOT EXISTS idx_metric_exp_sensor ON metrics(experiment_id,sensor_id)"); self.db.commit(); self.lock=threading.Lock()
    def save_many(self,items):
        rows=[(m.experiment_id,m.message_id,m.node_id,m.room_id,m.sensor_id,m.sensor_type,m.sequence_number,m.generated_at_utc.isoformat(),m.received_at_utc.isoformat(),m.processed_at_utc.isoformat(),m.latency_ms,m.deadline_ms,int(m.deadline_met),int(m.duplicate),int(m.operationally_accepted),m.configured_qos,m.degradation_profile,int(m.clock_anomaly)) for m in items]
        with self.lock: self.db.executemany("INSERT OR IGNORE INTO metrics(experiment_id,message_id,node_id,room_id,sensor_id,sensor_type,sequence_number,generated_at_utc,received_at_utc,processed_at_utc,latency_ms,deadline_ms,deadline_met,duplicate,operationally_accepted,configured_qos,degradation_profile,clock_anomaly) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",rows); self.db.commit()
    def count(self,experiment): return self.db.execute("SELECT COUNT(*) FROM metrics WHERE experiment_id=?",(experiment,)).fetchone()[0]
    def summary(self,experiment): return self.db.execute("SELECT sensor_type,COUNT(*),ROUND(AVG(latency_ms),3),SUM(deadline_met),SUM(duplicate),SUM(clock_anomaly) FROM metrics WHERE experiment_id=? GROUP BY sensor_type",(experiment,)).fetchall()
class Collector:
    def __init__(self,repo,maxsize=10000,batch=100,flush_ms=500): self.repo=repo; self.q=queue.Queue(maxsize); self.batch=batch; self.flush=flush_ms/1000; self.stop_event=threading.Event(); self.thread=threading.Thread(target=self._run,daemon=True); self.max_depth=0
    def start(self): self.thread.start()
    def put(self,m): self.q.put(m,timeout=2); self.max_depth=max(self.max_depth,self.q.qsize())
    def _run(self):
        pending=[]; deadline=time.monotonic()+self.flush
        while not self.stop_event.is_set() or not self.q.empty():
            timeout=max(0,deadline-time.monotonic())
            try: pending.append(self.q.get(timeout=timeout))
            except queue.Empty: pass
            if len(pending)>=self.batch or (pending and time.monotonic()>=deadline): self.repo.save_many(pending); pending=[]; deadline=time.monotonic()+self.flush
        if pending: self.repo.save_many(pending)
    def stop(self): self.stop_event.set(); self.thread.join(timeout=10)
