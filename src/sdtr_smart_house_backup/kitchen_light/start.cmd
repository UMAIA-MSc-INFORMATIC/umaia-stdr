@echo off
setlocal
set /p "SDTR_MQTT_PASSWORD=MQTT password: "
.venv\Scripts\python.exe light_node.py --config core.yaml
set "SDTR_MQTT_PASSWORD="
endlocal
