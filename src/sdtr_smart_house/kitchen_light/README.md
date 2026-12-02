# Cozinha light v2

Substitui a pasta anterior por esta, preservando uma cópia de segurança.

1. Instala Python 3.10+ e executa `install.cmd` uma vez.
2. Confirma IP e porta em `core.yaml` (configuração local única).
3. Executa `start.cmd`, introduz a senha.
4. Deixa o processo aberto. O Web Controller envia experiment ID, QoS, duração, seed e START/STOP via MQTT.
5. O nó regressa a READY para a próxima configuração sem reiniciar.

Não precisas editar `core.yaml` entre ensaios. Não executes o antigo `light_node.py` em paralelo.
