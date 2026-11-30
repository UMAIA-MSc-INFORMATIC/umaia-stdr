"""SQLite asynchronous-boundary repository (caller may feed it from a queue)."""
import sqlite3
class MetricsRepository:
 def __init__(self,path):
  self.db=sqlite3.connect(path); self.db.execute("""CREATE TABLE IF NOT EXISTS metrics(experiment_id TEXT,message_id TEXT,sensor_id TEXT,sensor_type TEXT,sequence_number INTEGER,latency_ms REAL,deadline_ms INTEGER,deadline_met INTEGER,duplicate INTEGER,operationally_accepted INTEGER,PRIMARY KEY(experiment_id,message_id,duplicate))"""); self.db.commit()
 def save(self,m):
  self.db.execute("INSERT OR REPLACE INTO metrics VALUES(?,?,?,?,?,?,?,?,?,?)",(m.experiment_id,m.message_id,m.sensor_id,m.sensor_type,m.sequence_number,m.latency_ms,m.deadline_ms,int(m.deadline_met),int(m.duplicate),int(m.operationally_accepted))); self.db.commit()
