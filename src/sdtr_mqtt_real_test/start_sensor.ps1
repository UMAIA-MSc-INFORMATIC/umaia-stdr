$env:SDTR_MQTT_HOST = "192.168.1.147"
$env:SDTR_MQTT_PORT = "40000"
$env:SDTR_MQTT_USERNAME = "sdtr"
$env:SDTR_MQTT_PASSWORD = Read-Host "MQTT password"
python .\temperature_sensor.py --count 10 --qos 1
