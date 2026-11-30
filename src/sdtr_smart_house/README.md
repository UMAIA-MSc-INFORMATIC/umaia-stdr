# SDTR Smart House

Runnable, parameterized implementation of the core MQTT experiment.

## Core rules
- QoS 0 or 1 only.
- `ByPass` degradation only.
- Three periodic sensors per virtual room.
- Door and presence remain independent event sensors.
- Control messages always use QoS 1; experiment data uses configured QoS.
- Telemetry/events are never retained.
- Persistence is outside the synchronous temporal-processing path.

## Setup
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
pytest -q
```
Start Mosquitto, set `SDTR_MQTT_HOST`, then:
```bash
python temperature_sensor.py --help
python temperature_sensor.py --node-id windows-rooms --room-id T1.01 --experiment-id EXP-DEMO --qos 0 --degradation-profile ByPass
uvicorn sdtr.web:app --host 127.0.0.1 --port 8080
```
Open http://127.0.0.1:8080/docs. Complementary experiments may select QoS 2 or degradation profiles; the CORE schema rejects them.
