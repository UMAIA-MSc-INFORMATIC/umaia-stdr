import sys
from pathlib import Path as _Path
sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))
from sdtr.config import load
c=load(); print("CONFIG_VALID",c["experiment_model"].model_dump(mode="json")); print("MQTT",c["mqtt"]["mode"],c["mqtt"]["host"],c["mqtt"]["port"])
