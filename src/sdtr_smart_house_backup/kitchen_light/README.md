# Cozinha - Windows light

Instala apenas Python 3.10+; VS Code, Git, SQLite e Mosquitto não são necessários.

1. Edita `core.yaml` se endereço, experimento ou QoS mudarem.
2. Executa `install.cmd` uma vez.
3. Executa `start.cmd` em cada ensaio.
4. Termina com `Ctrl+C`.

Teste finito:

```cmd
set SDTR_MQTT_PASSWORD=A_SUA_SENHA
.venv\Scripts\python.exe light_node.py --config core.yaml --count 5
```

O pacote publica luminosidade, temperatura e humidade. Toda configuração não secreta está em `core.yaml`.
