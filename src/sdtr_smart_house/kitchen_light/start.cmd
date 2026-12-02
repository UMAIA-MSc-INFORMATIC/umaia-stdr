@echo off
setlocal
set /p "SDTR_MQTT_PASSWORD=MQTT password: "
.venv\Scripts\python.exe run.py --config core.yaml
endlocal
