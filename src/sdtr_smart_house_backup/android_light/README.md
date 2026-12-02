# Sala - Android light com Termux

Pré-requisito: Termux instalado a partir de F-Droid, não a versão antiga da Play Store.

1. Copia esta pasta para o armazenamento do telemóvel.
2. No Termux, entra na pasta e executa `bash install_termux.sh`.
3. Desativa a otimização de bateria para Termux.
4. Mantém Termux em foreground e executa `bash start_termux.sh`.
5. Termina com `Ctrl+C`.

Teste finito:

```bash
export SDTR_MQTT_PASSWORD='A_SUA_SENHA'
python light_node.py --config core.yaml --count 5
```

Publica luminosidade, temperatura, humidade, porta e presença. Toda configuração não secreta está em `core.yaml`.
