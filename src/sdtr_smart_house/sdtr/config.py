"""Configuration loading with CLI > environment > YAML > defaults precedence."""
import os, yaml
from pathlib import Path
def load_yaml(path):
    p=Path(path); return yaml.safe_load(p.read_text(encoding="utf-8")) if p.exists() else {}
def mqtt_settings(path="config/core.yaml", cli_host=None, cli_port=None):
    data=load_yaml(path).get("mqtt",{}); host=cli_host or os.getenv("SDTR_MQTT_HOST") or data.get("host")
    port=cli_port or int(os.getenv("SDTR_MQTT_PORT", data.get("port",1883)))
    if not host: raise ValueError("MQTT broker not configured: use --broker-host, SDTR_MQTT_HOST, or config YAML")
    return {**data,"host":host,"port":port}
