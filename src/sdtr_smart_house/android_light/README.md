# Android light v2 (Samsung S10 / Termux)

Dependências: Python, Paho MQTT e PyYAML. **Não instala Pydantic.**

1. Copia a pasta para `~/storage/shared/Download/android_light`.
2. No Termux, executa `bash install_termux.sh` se necessário.
3. Mantém Termux em foreground, desativa otimização de bateria, ativa `termux-wake-lock`.
4. Executa `bash start_termux.sh` e introduz a senha.
5. Aguarda CONFIG e START. Os experimentos seguintes chegam por MQTT, sem editar YAML nem reiniciar Termux.

Apenas endereço do broker e identidade do nó ficam em `core.yaml`.
