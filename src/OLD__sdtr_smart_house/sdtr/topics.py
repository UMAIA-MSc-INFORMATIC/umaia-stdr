"""Canonical MQTT topic construction."""
TELEMETRY="sdtr/telemetry/{room_id}/{sensor_type}"
EVENTS="sdtr/events/{room_id}/{sensor_type}"
CONFIG="sdtr/control/config"; START="sdtr/control/start"; STOP="sdtr/control/stop"; ABORT="sdtr/control/abort"
def data_topic(room_id,sensor_type): return (EVENTS if sensor_type in {"door","presence"} else TELEMETRY).format(room_id=room_id,sensor_type=sensor_type)
def status_topic(node_id): return f"sdtr/nodes/{node_id}/status"
def summary_topic(node_id): return f"sdtr/nodes/{node_id}/summary"
