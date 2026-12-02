# Validation report

- Python compile check: passed.
- Automated tests: 7 passed.
- In-memory CORE simulation: 5 sensor types, 50 messages, zero schema errors.
- Contracts exported as JSON Schema under `schemas/`.
- CORE guardrails: QoS 0/1 only; degradation `ByPass`; no per-sensor overrides.
- Complementary mode: QoS 0/1/2 and configurable degradation profiles.
- MQTT data messages: non-retained; configured experimental QoS.
- MQTT control messages: QoS 1, outside the measured data path.
- Processor: duplicate detection and foreign-experiment rejection verified.
- Room Simulator: 20 rooms produce 60 periodic sensor definitions.

## Boundary of this validation
The in-memory broker validates application behavior and contracts deterministically. A real Mosquitto/Wi-Fi run is still required to validate network connectivity, OS scheduling, clock synchronization and measured latency on the final physical nodes.
