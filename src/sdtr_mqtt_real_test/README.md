# Real MQTT temperature sensor test

1. Create and activate a Python virtual environment.
2. Install `requirements.txt`.
3. Keep `mosquitto_sub` running inside Ubuntu.
4. Run `start_sensor.ps1` from Windows PowerShell.

Ubuntu subscriber:

`mosquitto_sub -h 127.0.0.1 -p 1883 -u sdtr -P 'YOUR_PASSWORD' -t 'sdtr/#' -v`

Windows setup:

`py -m venv .venv`

`.\.venv\Scripts\Activate.ps1`

`python -m pip install -r requirements.txt`

`.\start_sensor.ps1`

The sensor publishes ten schema-validated messages to `sdtr/telemetry/T1.01/temperature`, every two seconds, with QoS 1 and no retained message.
