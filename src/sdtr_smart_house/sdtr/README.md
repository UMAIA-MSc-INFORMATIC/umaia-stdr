# SDTR Web Metrics Patch v2.1

Substitui apenas `sdtr/web.py` na versão v2.0 do projeto. Não altera sensores, Coordinator, contratos MQTT ou dados SQLite.

## Instalação
1. Faz backup do `sdtr/web.py` atual.
2. Copia este `web.py` para `sdtr/web.py`.
3. Na raiz do projeto: `python -m py_compile sdtr/web.py`.
4. Reinicia o Uvicorn: `python -m uvicorn sdtr.web:app --host 127.0.0.1 --port 8080`.
5. Abre `http://127.0.0.1:8080` e seleciona **Resultados por experimento**.

## Funcionalidades
- Métricas com rótulos e unidades em vez de arrays numéricos.
- Resumo por sensor e nó: recebidas, únicas, latência média, P95, P99, deadlines, anomalias e perdas.
- Página de histórico por `experiment_id`, incluindo pilotos anteriores.
- Proteção contra reutilização acidental de um ID já persistido.
- API `GET /api/experiments` e `GET /api/experiments/{experiment_id}`.

## Semântica das métricas
- `received`: linhas gravadas em `metrics`.
- `unique_received`: linhas não marcadas como duplicadas.
- `clock_anomalies`: latências negativas, não são violações reais de deadline.
- `deadline_met` e `deadline_missed`: apenas mensagens únicas com latência não negativa.
- `post_publish_missing`: `published_count - unique_received`, quando existe `ProducerSummary`.
- Média/P95/P99: calculados apenas sobre latências não negativas e não duplicadas.

## Limites
- O patch não reconstitui métricas que não foram persistidas.
- A tabela antiga `metrics` pode não guardar a terceira duplicação do mesmo messageId.
- P95/P99 são percentis interpolados; amostras pequenas exigem interpretação cautelosa.
- As estatísticas temporais do Windows Cozinha podem ser enviesadas pela dessincronização de relógio.
- Não foi possível testar o patch no browser do utilizador; validação final deve ser feita localmente.
