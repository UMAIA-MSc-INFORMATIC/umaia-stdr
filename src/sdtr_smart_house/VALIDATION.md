# Audit and validation: v2.0 pilot

- Python syntax compilation: PASS.
- Dynamic configuration CORE guardrails: PASS.
- In-memory protocol with three nodes, 11 sensors, producer summaries and SQLite: PASS.
- Two consecutive experiments (QoS 0 then QoS 1) without changing remote YAML or restarting node instances: PASS.
- Tests: 2/2 PASS.
- Broker, Wi-Fi, Windows scheduler and Android background execution: NOT TESTED in this environment.

## Remaining limitations
- Threads are used for virtual rooms; this changes load relative to the previous subprocess Room Simulator.
- Final loss reconciliation and detailed latency percentiles are not yet implemented.
- SQLite's existing metrics uniqueness constraint cannot retain more than one repeated duplicate per message ID.
- Abort sends MQTT abort but the Coordinator may wait for timeout to mark the run failed.
- Node statuses are retained for operational visibility. Experiment config is retained, so new nodes receive the latest config.
- Dashboard is a working minimal UI, not yet a full analytical observability dashboard.
- Do not treat the package as validated for official T01-T08 until the real 3-node pilot passes.
