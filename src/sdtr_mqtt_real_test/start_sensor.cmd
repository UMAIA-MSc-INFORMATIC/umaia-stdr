@echo off
setlocal

rem ==========================================================
rem SDTR - Temperature Sensor
rem Configuração temporária do cliente MQTT
rem ==========================================================

set "SDTR_MQTT_HOST=192.168.1.147"
set "SDTR_MQTT_PORT=40000"
set "SDTR_MQTT_USERNAME=sdtr"

set /p "SDTR_MQTT_PASSWORD=MQTT password: "

echo.
echo Starting temperature sensor...
echo Broker: %SDTR_MQTT_HOST%:%SDTR_MQTT_PORT%
echo User: %SDTR_MQTT_USERNAME%
echo.

python temperature_sensor.py --count 10 --qos 1

set "SDTR_MQTT_PASSWORD="

echo.
echo Sensor execution finished.
pause

endlocal