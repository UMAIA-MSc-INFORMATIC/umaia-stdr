#!/data/data/com.termux/files/usr/bin/bash
set -e
read -s -p "MQTT password: " SDTR_MQTT_PASSWORD
echo
export SDTR_MQTT_PASSWORD
termux-wake-lock 2>/dev/null || true
python light_node.py --config core.yaml
