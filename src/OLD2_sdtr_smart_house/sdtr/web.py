from fastapi import FastAPI
from .config import load
from .storage import Repository
app=FastAPI(title="SDTR Controller",version="1.0.0")
@app.get("/api/health")
def health(): return {"status":"ok"}
@app.get("/api/config")
def config():
    c=load(); return {"mqtt":{k:v for k,v in c["mqtt"].items() if k!="password"},"experiment":c["experiment_model"].model_dump(mode="json")}
@app.get("/api/metrics/summary")
def summary():
    c=load(); return {"experiment_id":c["experiment_model"].experiment_id,"rows":Repository(c["central"]["database_path"]).summary(c["experiment_model"].experiment_id)}
