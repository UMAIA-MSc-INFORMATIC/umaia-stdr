#!/usr/bin/env python3
"""SDTR Android/Termux lightweight room node without Pydantic.

Dependencies: paho-mqtt and PyYAML only.
Configuration: core.yaml. Secret: environment variable named by mqtt.password_env.
Publishes luminosity, temperature, humidity, door and presence concurrently.
Supports automatic duration, compact status, Ctrl+C and MQTT STOP.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import signal
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
import yaml

STOP_TOPIC = "sdtr/control/stop"
SENSOR_TYPES = {"luminosity", "temperature", "humidity", "door", "presence"}
PERIODIC_TYPES = {"luminosity", "temperature", "humidity"}
PROFILES = {"ByPass", "Medium_Signal", "Poor_Signal"}


def utc_iso() -> str:
    """Return an ISO-8601 UTC timestamp accepted by the central Pydantic schema."""
    return datetime.now(timezone.utc).isoformat()


def require(mapping: dict[str, Any], key: str, location: str) -> Any:
    if key not in mapping:
        raise ValueError(f"Missing {location}.{key}")
    return mapping[key]


def load_config(path: str) -> dict[str, Any]:
    """Load and validate all configuration used by the Android node."""
    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Configuration not found: {config_path}")
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(config, dict):
        raise ValueError("core.yaml must contain a YAML object")
    for section in ("mqtt", "experiment", "node", "sensors", "degradation_profiles", "runtime"):
        if not isinstance(config.get(section), dict):
            raise ValueError(f"Missing or invalid section: {section}")

    m, e, n, r = config["mqtt"], config["experiment"], config["node"], config["runtime"]
    for key in ("host", "port", "username"):
        require(m, key, "mqtt")
    for key in ("mode", "experiment_id", "qos", "degradation_profile", "random_seed"):
        require(e, key, "experiment")
    for key in ("node_id", "room_id", "sensors"):
        require(n, key, "node")
    for key in ("duration_seconds", "status_interval_seconds", "log_each_message", "stop_on_mqtt_command"):
        require(r, key, "runtime")

    if not isinstance(n["sensors"], list) or not n["sensors"]:
        raise ValueError("node.sensors must be a non-empty list")
    unknown = set(n["sensors"]) - SENSOR_TYPES
    if unknown:
        raise ValueError(f"Unsupported sensors: {sorted(unknown)}")
    for sensor_type in n["sensors"]:
        if sensor_type not in config["sensors"]:
            raise ValueError(f"Missing sensors.{sensor_type}")

    if e["degradation_profile"] not in PROFILES:
        raise ValueError("Unknown degradation profile")
    if e["degradation_profile"] not in config["degradation_profiles"]:
        raise ValueError("Missing selected degradation profile definition")
    if e["mode"] == "CORE" and (int(e["qos"]) not in (0, 1) or e["degradation_profile"] != "ByPass"):
        raise ValueError("CORE permits QoS 0/1 and ByPass only")
    if int(r["duration_seconds"]) <= 0 or int(r["status_interval_seconds"]) <= 0:
        raise ValueError("Runtime durations must be positive")
    if not 1 <= int(m["port"]) <= 65535:
        raise ValueError("mqtt.port is invalid")
    return config


def validate_payload(payload: dict[str, Any]) -> None:
    """Lightweight producer-side validation; central Processor remains authoritative."""
    required = {
        "schema_version", "experiment_id", "message_id", "sequence_number",
        "node_id", "room_id", "sensor_id", "sensor_type", "trigger_type",
        "value", "unit", "temporal_class", "deadline_ms", "configured_qos",
        "degradation_profile", "generated_at_utc", "publish_requested_at_utc",
        "simulated_delay_ms", "simulated_drop",
    }
    missing = required - payload.keys()
    if missing:
        raise ValueError(f"Payload missing fields: {sorted(missing)}")
    if payload["schema_version"] != "1.0":
        raise ValueError("Unsupported schema_version")
    if payload["sequence_number"] < 1 or payload["deadline_ms"] <= 0:
        raise ValueError("Invalid sequence or deadline")
    if payload["sensor_type"] not in SENSOR_TYPES:
        raise ValueError("Invalid sensor_type")
    periodic = payload["sensor_type"] in PERIODIC_TYPES
    if periodic and (payload["trigger_type"] != "PERIODIC" or payload["temporal_class"] != "SOFT"):
        raise ValueError("Invalid periodic semantics")
    if not periodic and (payload["trigger_type"] != "EVENT" or payload["temporal_class"] != "FIRM"):
        raise ValueError("Invalid event semantics")


def main() -> int:
    parser = argparse.ArgumentParser(description="SDTR Android room node for Termux")
    parser.add_argument("--config", default="core.yaml")
    parser.add_argument("--count", type=int, default=0, help="Messages per sensor; 0 uses duration_seconds")
    args = parser.parse_args()

    try:
        config = load_config(args.config)
    except Exception as error:
        print(f"CONFIGURATION_ERROR: {error}")
        return 2

    m, e, n, runtime = config["mqtt"], config["experiment"], config["node"], config["runtime"]
    password_name = m.get("password_env", "SDTR_MQTT_PASSWORD")
    password = os.getenv(password_name)
    if not password:
        print(f"CONFIGURATION_ERROR: Set environment variable {password_name}")
        return 2

    stop_event = threading.Event()
    connected_event = threading.Event()
    state_lock = threading.Lock()
    stop_reason = {"value": "UNKNOWN"}
    connection_error: list[str] = []
    counters: dict[str, dict[str, int]] = {}
    summaries: dict[str, dict[str, int]] = {}

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=n["node_id"], protocol=mqtt.MQTTv5)
    client.username_pw_set(m["username"], password)

    def request_stop(reason: str) -> None:
        if not stop_event.is_set():
            stop_reason["value"] = reason
            print(f"STOP_REQUESTED reason={reason}", flush=True)
            stop_event.set()

    def on_connect(client_: mqtt.Client, userdata: object, flags: mqtt.ConnectFlags, reason_code: mqtt.ReasonCode, properties: mqtt.Properties | None) -> None:
        if reason_code != 0:
            connection_error.append(str(reason_code))
            connected_event.set()
            return
        if bool(runtime["stop_on_mqtt_command"]):
            client_.subscribe(STOP_TOPIC, qos=1)
        connected_event.set()

    def on_message(client_: mqtt.Client, userdata: object, message: mqtt.MQTTMessage) -> None:
        if message.topic != STOP_TOPIC:
            return
        try:
            control = json.loads(message.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            print("CONTROL_IGNORED reason=INVALID_JSON", flush=True)
            return
        if control.get("experiment_id") != e["experiment_id"]:
            print("CONTROL_IGNORED reason=FOREIGN_EXPERIMENT", flush=True)
            return
        request_stop("MQTT_STOP")

    client.on_connect = on_connect
    client.on_message = on_message
    signal.signal(signal.SIGINT, lambda *_: request_stop("CTRL_C"))

    print(f"MQTT_CONNECTING broker={m['host']}:{m['port']} node={n['node_id']}", flush=True)
    try:
        client.connect(m["host"], int(m["port"]), int(m.get("keepalive_seconds", 30)))
        client.loop_start()
        if not connected_event.wait(10):
            print("CONNECTION_ERROR: timeout")
            return 3
        if connection_error:
            print(f"CONNECTION_ERROR: {connection_error[0]}")
            return 4

        print(
            f"NODE_READY node={n['node_id']} room={n['room_id']} sensors={n['sensors']} "
            f"experiment={e['experiment_id']} duration_seconds={runtime['duration_seconds']}",
            flush=True,
        )

        def worker(sensor_type: str) -> None:
            sensor = config["sensors"][sensor_type]
            profile_name = e["degradation_profile"]
            profile = config["degradation_profiles"][profile_name]
            seed_part = int(hashlib.sha256(f"{n['node_id']}:{n['room_id']}:{sensor_type}".encode()).hexdigest()[:8], 16)
            rng = random.Random(int(e["random_seed"]) + seed_part)
            periodic = sensor_type in PERIODIC_TYPES
            value = sensor.get("initial")
            sequence = 0
            stats = {"generated": 0, "publish_attempts": 0, "published": 0, "simulated_drops": 0, "publish_errors": 0}
            with state_lock:
                counters[sensor_type] = stats.copy()

            while not stop_event.is_set() and (args.count == 0 or sequence < args.count):
                sequence += 1
                stats["generated"] += 1
                generated = utc_iso()
                delay_ms = max(0, round(profile["base_delay_ms"] + rng.uniform(-profile["jitter_ms"], profile["jitter_ms"])))
                dropped = rng.random() < profile["loss_probability"]
                if delay_ms and stop_event.wait(delay_ms / 1000):
                    break

                if periodic:
                    value = round(min(sensor["maximum"], max(sensor["minimum"], value + rng.uniform(-sensor["max_step"], sensor["max_step"]))), 2)
                elif sensor_type == "door":
                    value = "OPEN" if value != "OPEN" else "CLOSED"
                else:
                    value = "DETECTED" if value != "DETECTED" else "CLEARED"

                sensor_id = f"{n['room_id']}-{sensor_type}"
                payload = {
                    "schema_version": "1.0",
                    "experiment_id": e["experiment_id"],
                    "message_id": f"{e['experiment_id']}:{sensor_id}:{sequence:06d}",
                    "sequence_number": sequence,
                    "node_id": n["node_id"],
                    "room_id": n["room_id"],
                    "sensor_id": sensor_id,
                    "sensor_type": sensor_type,
                    "trigger_type": "PERIODIC" if periodic else "EVENT",
                    "value": value,
                    "unit": sensor["unit"],
                    "temporal_class": "SOFT" if periodic else "FIRM",
                    "deadline_ms": int(sensor["deadline_ms"]),
                    "configured_qos": int(e["qos"]),
                    "degradation_profile": profile_name,
                    "generated_at_utc": generated,
                    "publish_requested_at_utc": utc_iso(),
                    "simulated_delay_ms": delay_ms,
                    "simulated_drop": dropped,
                }
                try:
                    validate_payload(payload)
                except ValueError as error:
                    stats["publish_errors"] += 1
                    print(f"PAYLOAD_ERROR sensor={sensor_id} seq={sequence} error={error}", flush=True)
                    continue

                if dropped:
                    stats["simulated_drops"] += 1
                else:
                    stats["publish_attempts"] += 1
                    family = "telemetry" if periodic else "events"
                    topic = f"sdtr/{family}/{n['room_id']}/{sensor_type}"
                    try:
                        info = client.publish(topic, json.dumps(payload, separators=(",", ":")), qos=int(e["qos"]), retain=False)
                        info.wait_for_publish(timeout=10)
                        if info.rc != mqtt.MQTT_ERR_SUCCESS:
                            raise RuntimeError(f"publish rc={info.rc}")
                        stats["published"] += 1
                        if bool(runtime["log_each_message"]):
                            print(f"PUBLISHED sensor={sensor_id} seq={sequence} value={value}", flush=True)
                    except Exception as error:
                        stats["publish_errors"] += 1
                        print(f"PUBLISH_ERROR sensor={sensor_id} seq={sequence} error={error}", flush=True)

                with state_lock:
                    counters[sensor_type] = stats.copy()
                interval = sensor["period_ms"] / 1000 if periodic else rng.randint(sensor["event_interval_min_ms"], sensor["event_interval_max_ms"]) / 1000
                if args.count == 0 or sequence < args.count:
                    if stop_event.wait(interval):
                        break

            with state_lock:
                counters[sensor_type] = stats.copy()
                summaries[sensor_type] = stats.copy()

        threads = [threading.Thread(target=worker, args=(sensor_type,), name=f"sensor-{sensor_type}", daemon=True) for sensor_type in n["sensors"]]
        started = time.monotonic()
        deadline = started + float(runtime["duration_seconds"])
        next_status = started + float(runtime["status_interval_seconds"])
        for thread in threads:
            thread.start()

        while not stop_event.is_set() and any(thread.is_alive() for thread in threads):
            now = time.monotonic()
            if args.count == 0 and now >= deadline:
                request_stop("DURATION_COMPLETED")
                break
            if now >= next_status:
                with state_lock:
                    compact = {name: {"generated": stats["generated"], "published": stats["published"], "errors": stats["publish_errors"]} for name, stats in counters.items()}
                print(f"STATUS elapsed_seconds={round(now-started,1)} counters={json.dumps(compact,sort_keys=True)}", flush=True)
                next_status = now + float(runtime["status_interval_seconds"])
            stop_event.wait(0.25)

        for thread in threads:
            thread.join(timeout=5)
        if stop_reason["value"] == "UNKNOWN":
            stop_reason["value"] = "COUNT_COMPLETED"

    except Exception as error:
        print(f"NODE_ERROR: {type(error).__name__}: {error}", flush=True)
        return 5
    finally:
        stop_event.set()
        try:
            client.disconnect()
            client.loop_stop()
        except Exception:
            pass

    print(f"NODE_STOPPED node={n['node_id']} reason={stop_reason['value']}", flush=True)
    print(f"SUMMARY {json.dumps(summaries,sort_keys=True)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
