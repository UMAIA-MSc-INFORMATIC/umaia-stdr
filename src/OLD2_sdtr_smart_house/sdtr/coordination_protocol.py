"""Stable coordination wire protocol, independent of Pydantic and platform."""
import hashlib
import json
from datetime import datetime, timezone

CONFIG = 'sdtr/control/config'
START = 'sdtr/control/start'
STOP = 'sdtr/control/stop'
ABORT = 'sdtr/control/abort'

def status_topic(node): return f'sdtr/nodes/{node}/status'
def summary_topic(node): return f'sdtr/nodes/{node}/summary'
def utc(): return datetime.now(timezone.utc).isoformat()

def common_fields(experiment, duration=None):
    """Hash only fields present on all three devices; not machine-specific YAML."""
    return dict(experiment_id=str(experiment['experiment_id']), mode=str(experiment['mode']),
                qos=int(experiment['qos']), degradation_profile=str(experiment['degradation_profile']),
                random_seed=int(experiment['random_seed']),
                duration_seconds=int(duration if duration is not None else experiment['duration_seconds']))

def fingerprint(fields):
    return hashlib.sha256(json.dumps(fields, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

def parse(payload):
    result = json.loads(payload)
    if not isinstance(result, dict): raise ValueError('MQTT control payload must be object')
    return result
