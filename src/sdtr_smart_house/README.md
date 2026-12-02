# SDTR Smart House 2.0: Web Experiment Controller

## Topologia
- Umbrel: Mosquitto `192.168.1.147:40000` (encaminhado internamente para 1883).
- Windows central: Web UI, Coordinator, Message Processor, SQLite e quartos virtuais.
- Windows Cozinha: `kitchen_light/` com 3 sensores.
- Android S10: `android_light/` com 5 sensores e sem Pydantic.

## Configuração
**Todos os parâmetros experimentais** ficam no `config/core.yaml` do Windows central e podem ser alterados pela Web em cada execução. Os `core.yaml` dos nós remotos guardam apenas MQTT e identidade. Senha em `SDTR_MQTT_PASSWORD`, nunca no YAML.

## Instalação central
```cmd
py -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
set "SDTR_MQTT_PASSWORD=SUA_SENHA"
```

## Arranque
1. Cozinha: `start.cmd` (deixar aberto).
2. Android: `bash start_termux.sh` (deixar aberto).
3. Central, terminal separado: `python -m sdtr.node --config config/node_central.yaml`.
4. Central, outro terminal: `uvicorn sdtr.web:app --host 127.0.0.1 --port 8080`.
5. Abrir `http://127.0.0.1:8080` e clicar **Prepare & Start**.

A Web inicia o Processor internamente: **não** inicies `sdtr.message_processor` em paralelo.

## Repetir
Escolhe novo ID, QoS e quartos na Web. Os três nós permanecem ligados e recebem CONFIG/START novos por MQTT. Não editar YAML remoto.

## CORE
- QoS 0/1, ByPass, 1/5/10/20 quartos, duração oficial 300 s, drenagem 10 s.
- QoS 2 e degradação são permitidos apenas em modo COMPLEMENTARY.
- Controlo QoS 1, dados com QoS experimental, nunca retained.
- O Processor marca `processed_at_utc` antes da escrita SQLite.
- A UI é local; não expor a porta 8080 publicamente.

## Limites e auditoria
- Este é um pacote de **piloto integrado**: validação automática interna não substitui teste no Umbrel e nos três dispositivos.
- Os quartos são simulados por threads num processo, diferente do Room Simulator antigo por subprocessos. Não misturar resultados.
- O modelo SQLite antigo limita a persistência de múltiplas duplicações do mesmo `message_id`.
- O dashboard mostra agregados provisórios e eventos do Coordinator, não gráficos de percentis P95/P99 ainda.
- A reconciliação final de perdas exige comparação de `producer_summaries` com métricas únicas; a tabela é persistida, mas o relatório final ainda precisa de implementação.
