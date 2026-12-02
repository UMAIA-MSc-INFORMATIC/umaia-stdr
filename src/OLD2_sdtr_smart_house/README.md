# SDTR Smart House 1.0

Pacote completo para o núcleo experimental MQTT. Toda a parametrização funcional está em `config/core.yaml`; a senha fica apenas em `SDTR_MQTT_PASSWORD`.

## Arquitetura

- Umbrel/Ubuntu: Mosquitto em `1883`, exposto em `192.168.1.147:40000`.
- Windows central: Processor, SQLite, Coordinator, Room Simulator e API Web.
- `kitchen_light/`: publishers mínimos para o segundo Windows.
- `android_light/`: publishers mínimos para Android/Termux.

## Instalação no Windows central

```powershell
py -m venv .venv
& .\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
$env:SDTR_MQTT_PASSWORD = "A_SUA_SENHA"
python scripts\validate_config.py
pytest -q
```

## Teste interno sem rede

Mude temporariamente `mqtt.mode` para `inmemory` ou execute:

```powershell
python scripts\smoke_inmemory.py
```

## Primeiro piloto real

Terminal 1:

```powershell
python -m sdtr.message_processor --config config/core.yaml
```

Terminal 2:

```powershell
python temperature_sensor.py --config config/core.yaml --count 10
```

Pare o Processor com `Ctrl+C`. O resumo e a contagem SQLite serão apresentados.

## Room Simulator

Lança 3 processos por quarto conforme `experiment.room_count`:

```powershell
python -m sdtr.room_simulator --config config/core.yaml --count 10
```

Sem `--count`, executa continuamente.

## Coordinator

```powershell
python -m sdtr.coordinator --config config/core.yaml --start
```

Publica CONFIG retained em QoS 1 e START não-retained em QoS 1. O QoS experimental permanece no payload e nos dados.

## Web API

```powershell
uvicorn sdtr.web:app --host 127.0.0.1 --port 8080
```

Abra `http://127.0.0.1:8080/docs`.

## Exportar métricas

```powershell
python scripts\export_metrics.py
```

## Regras CORE

- QoS 0/1; `ByPass`; 1/5/10/20 quartos; 3 sensores periódicos por quarto.
- Telemetria/eventos nunca retained.
- Controlo QoS 1.
- `processed_at_utc` é capturado antes da fila e do SQLite.
- Latência negativa é `clock_anomaly` e não é aceite operacionalmente.
- SQLite usa escrita assíncrona em batch.
