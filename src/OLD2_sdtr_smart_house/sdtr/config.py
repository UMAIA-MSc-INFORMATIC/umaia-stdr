"""Single-source YAML configuration and environment-secret handling."""
from pathlib import Path
import os,yaml
from .contracts import ExperimentConfig

def load(path="config/core.yaml"):
    p=Path(path)
    if not p.exists(): raise FileNotFoundError(f"Configuration not found: {p}")
    data=yaml.safe_load(p.read_text(encoding="utf-8"))
    mqtt=data["mqtt"]; password=os.getenv(mqtt.get("password_env","SDTR_MQTT_PASSWORD"))
    data["mqtt_effective"]={**mqtt,"password":password}
    exp=data["experiment"]
    data["experiment_model"]=ExperimentConfig(schema_version=data["schema_version"],**exp)
    if mqtt["mode"]=="real" and not password: raise ValueError(f"Set environment variable {mqtt.get('password_env','SDTR_MQTT_PASSWORD')}")
    return data
