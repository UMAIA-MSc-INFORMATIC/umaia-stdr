#!/data/data/com.termux/files/usr/bin/bash
read -s -p 'MQTT password: ' SDTR_MQTT_PASSWORD
export SDTR_MQTT_PASSWORD
termux-wake-lock 2>/dev/null || true
python run.py --config core.yaml
