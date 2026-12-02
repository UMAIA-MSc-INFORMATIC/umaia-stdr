#!/usr/bin/env python3
"""SDTR lightweight multi-sensor publisher for the kitchen node.

All non-secret settings are read from core.yaml. The MQTT password is read
from the environment variable named by mqtt.password_env.

Runtime behavior:
- publishes the configured kitchen sensors concurrently;
- stops automatically after runtime.duration_seconds;
- optionally stops on sdtr/control/stop for the active experiment;
- prints compact periodic status instead of one line per message;
- handles Ctrl+C and closes MQTT cleanly;
- prints a final per-sensor summary.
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
from typing import Any, Literal

import paho.mqtt.client as mqtt
import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

STOP_TOPIC = "sdtr/control/stop"


class SensorMessage(BaseModel):
    """Strict MQTT payload contract shared with the central processor."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    experiment_id: str
    message_id: str
    sequence_number: int = Field(ge=1)
    node_id: str
    room_id: str
    sensor_id: str
    sensor_type: Literal[
        "luminosity", "temperature", "humidity", "door", "presence"
    ]
    trigger_type: Literal["PERIODIC", "EVENT"]
    value: Any
    unit: str
    temporal_class: Literal["SOFT", "FIRM"]
    deadline_ms: int = Field(gt=0)
    configured_qos: int = Field(ge=0, le=2)
    degradation_profile: Literal["ByPass", "Medium_Signal", "Poor_Signal"]
    generated_at_utc: datetime
    publish_requested_at_utc: datetime
    simulated_delay_ms: int = Field(ge=0)
    simulated_drop: bool = False

    @model_validator(mode="after")
    def validate_semantics(self) -> "SensorMessage":
        periodic = self.sensor_type in ("luminosity", "temperature", "humidity")
        if periodic and (
            self.trigger_type != "PERIODIC" or self.temporal_class != "SOFT"
        ):
            raise ValueError("Periodic sensors must be PERIODIC/SOFT")
        if not periodic and (
            self.trigger_type != "EVENT" or self.temporal_class != "FIRM"
        ):
            raise ValueError("Event sensors must be EVENT/FIRM")
        return self


def load_config(path: str) -> dict[str, Any]:
    """Load and validate the configuration required by the light node."""

    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Configuration not found: {config_path}")

    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    for section in (
        "mqtt",
        "experiment",
        "node",
        "sensors",
        "degradation_profiles",
        "runtime",
    ):
        if section not in config:
            raise ValueError(f"Missing core.yaml section: {section}")

    experiment = config["experiment"]
    if experiment["mode"] == "CORE":
        if experiment["qos"] not in (0, 1):
            raise ValueError("CORE permits only QoS 0 or QoS 1")
        if experiment["degradation_profile"] != "ByPass":
            raise ValueError("CORE permits only the ByPass degradation profile")

    runtime = config["runtime"]
    if int(runtime["duration_seconds"]) <= 0:
        raise ValueError("runtime.duration_seconds must be greater than zero")
    if int(runtime["status_interval_seconds"]) <= 0:
        raise ValueError("runtime.status_interval_seconds must be greater than zero")

    return config


def main() -> int:
    """Run all configured sensors until duration, MQTT STOP, or Ctrl+C."""

    parser = argparse.ArgumentParser(description="SDTR lightweight kitchen node")
    parser.add_argument("--config", default="core.yaml")
    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Optional messages per sensor; 0 uses runtime.duration_seconds",
    )
    args = parser.parse_args()

    try:
        config = load_config(args.config)
    except (OSError, KeyError, TypeError, ValueError, yaml.YAMLError) as error:
        print(f"CONFIGURATION_ERROR: {error}")
        return 2

    mqtt_config = config["mqtt"]
    experiment = config["experiment"]
    node = config["node"]
    runtime = config["runtime"]

    password_variable = mqtt_config.get("password_env", "SDTR_MQTT_PASSWORD")
    password = os.getenv(password_variable)
    if not password:
        print(f"CONFIGURATION_ERROR: Set environment variable {password_variable}")
        return 2

    stop_event = threading.Event()
    connected_event = threading.Event()
    state_lock = threading.Lock()
    stop_reason = {"value": "UNKNOWN"}
    summaries: dict[str, dict[str, int]] = {}
    current_counts: dict[str, dict[str, int]] = {}
    connection_error: list[str] = []

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=node["node_id"],
        protocol=mqtt.MQTTv5,
    )
    client.username_pw_set(mqtt_config["username"], password)

    def request_stop(reason: str) -> None:
        """Set the common stop signal only once."""

        if not stop_event.is_set():
            stop_reason["value"] = reason
            print(f"STOP_REQUESTED reason={reason}")
            stop_event.set()

    def on_connect(
        mqtt_client: mqtt.Client,
        userdata: object,
        flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None,
    ) -> None:
        if reason_code != 0:
            connection_error.append(str(reason_code))
            connected_event.set()
            return

        if bool(runtime.get("stop_on_mqtt_command", True)):
            mqtt_client.subscribe(STOP_TOPIC, qos=1)

        connected_event.set()

    def on_message(
        mqtt_client: mqtt.Client,
        userdata: object,
        message: mqtt.MQTTMessage,
    ) -> None:
        if message.topic != STOP_TOPIC:
            return

        try:
            payload = json.loads(message.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            print("CONTROL_IGNORED reason=INVALID_STOP_PAYLOAD")
            return

        target_experiment = payload.get("experiment_id")
        if target_experiment != experiment["experiment_id"]:
            print(
                "CONTROL_IGNORED reason=FOREIGN_EXPERIMENT "
                f"received={target_experiment}"
            )
            return

        request_stop("MQTT_STOP")

    client.on_connect = on_connect
    client.on_message = on_message

    def handle_signal(signum: int, frame: object) -> None:
        request_stop("CTRL_C")

    signal.signal(signal.SIGINT, handle_signal)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, handle_signal)

    print(
        f"MQTT_CONNECTING broker={mqtt_config['host']}:{mqtt_config['port']} "
        f"node={node['node_id']}"
    )

    try:
        client.connect(
            mqtt_config["host"],
            int(mqtt_config["port"]),
            int(mqtt_config.get("keepalive_seconds", 30)),
        )
        client.loop_start()

        if not connected_event.wait(timeout=10):
            print("CONNECTION_ERROR: MQTT timeout after 10 seconds")
            return 3
        if connection_error:
            print(f"CONNECTION_ERROR: MQTT rejected connection: {connection_error[0]}")
            return 4

        print(
            f"NODE_READY node={node['node_id']} room={node['room_id']} "
            f"sensors={node['sensors']} experiment={experiment['experiment_id']} "
            f"duration_seconds={runtime['duration_seconds']}"
        )

        def sensor_worker(sensor_type: str) -> None:
            sensor_config = config["sensors"][sensor_type]
            profile_name = experiment["degradation_profile"]
            profile = config["degradation_profiles"][profile_name]
            seed_material = f"{node['node_id']}:{node['room_id']}:{sensor_type}"
            seed_offset = int(hashlib.sha256(seed_material.encode()).hexdigest()[:8], 16)
            randomizer = random.Random(experiment["random_seed"] + seed_offset)

            sequence_number = 0
            value = sensor_config.get("initial")
            periodic = sensor_type in ("luminosity", "temperature", "humidity")
            stats = {
                "generated": 0,
                "publish_attempts": 0,
                "published": 0,
                "simulated_drops": 0,
                "publish_errors": 0,
            }

            with state_lock:
                current_counts[sensor_type] = stats.copy()

            while not stop_event.is_set() and (
                args.count == 0 or sequence_number < args.count
            ):
                sequence_number += 1
                stats["generated"] += 1
                generated_at = datetime.now(timezone.utc)

                delay_ms = max(
                    0,
                    round(
                        profile["base_delay_ms"]
                        + randomizer.uniform(
                            -profile["jitter_ms"], profile["jitter_ms"]
                        )
                    ),
                )
                simulated_drop = (
                    randomizer.random() < profile["loss_probability"]
                )

                if delay_ms and stop_event.wait(delay_ms / 1000):
                    break

                if periodic:
                    value = round(
                        min(
                            sensor_config["maximum"],
                            max(
                                sensor_config["minimum"],
                                value
                                + randomizer.uniform(
                                    -sensor_config["max_step"],
                                    sensor_config["max_step"],
                                ),
                            ),
                        ),
                        2,
                    )
                elif sensor_type == "door":
                    value = "OPEN" if value != "OPEN" else "CLOSED"
                else:
                    value = "DETECTED" if value != "DETECTED" else "CLEARED"

                sensor_id = f"{node['room_id']}-{sensor_type}"
                message = SensorMessage(
                    experiment_id=experiment["experiment_id"],
                    message_id=(
                        f"{experiment['experiment_id']}:{sensor_id}:"
                        f"{sequence_number:06d}"
                    ),
                    sequence_number=sequence_number,
                    node_id=node["node_id"],
                    room_id=node["room_id"],
                    sensor_id=sensor_id,
                    sensor_type=sensor_type,
                    trigger_type="PERIODIC" if periodic else "EVENT",
                    value=value,
                    unit=sensor_config["unit"],
                    temporal_class="SOFT" if periodic else "FIRM",
                    deadline_ms=sensor_config["deadline_ms"],
                    configured_qos=experiment["qos"],
                    degradation_profile=profile_name,
                    generated_at_utc=generated_at,
                    publish_requested_at_utc=datetime.now(timezone.utc),
                    simulated_delay_ms=delay_ms,
                    simulated_drop=simulated_drop,
                )

                if simulated_drop:
                    stats["simulated_drops"] += 1
                else:
                    stats["publish_attempts"] += 1
                    topic_family = "telemetry" if periodic else "events"
                    topic = (
                        f"sdtr/{topic_family}/{node['room_id']}/{sensor_type}"
                    )
                    try:
                        publish_info = client.publish(
                            topic,
                            message.model_dump_json(),
                            qos=int(experiment["qos"]),
                            retain=False,
                        )
                        publish_info.wait_for_publish(timeout=10)
                        if publish_info.rc != mqtt.MQTT_ERR_SUCCESS:
                            raise RuntimeError(
                                f"MQTT publish rc={publish_info.rc}"
                            )
                        stats["published"] += 1
                        if bool(runtime.get("log_each_message", False)):
                            print(
                                f"PUBLISHED sensor={sensor_id} "
                                f"seq={sequence_number} value={value}"
                            )
                    except Exception as error:
                        stats["publish_errors"] += 1
                        print(
                            f"PUBLISH_ERROR sensor={sensor_id} "
                            f"seq={sequence_number} error={error}"
                        )

                with state_lock:
                    current_counts[sensor_type] = stats.copy()

                if periodic:
                    interval_seconds = sensor_config["period_ms"] / 1000
                else:
                    interval_seconds = randomizer.randint(
                        sensor_config["event_interval_min_ms"],
                        sensor_config["event_interval_max_ms"],
                    ) / 1000

                if args.count == 0 or sequence_number < args.count:
                    if stop_event.wait(interval_seconds):
                        break

            with state_lock:
                summaries[sensor_type] = stats.copy()
                current_counts[sensor_type] = stats.copy()

        workers = [
            threading.Thread(
                target=sensor_worker,
                args=(sensor_type,),
                name=f"sensor-{sensor_type}",
                daemon=True,
            )
            for sensor_type in node["sensors"]
        ]

        started_at = time.monotonic()
        deadline = started_at + float(runtime["duration_seconds"])
        next_status = started_at + float(runtime["status_interval_seconds"])

        for worker in workers:
            worker.start()

        while not stop_event.is_set() and any(worker.is_alive() for worker in workers):
            now = time.monotonic()

            if args.count == 0 and now >= deadline:
                request_stop("DURATION_COMPLETED")
                break

            if now >= next_status:
                with state_lock:
                    compact = {
                        sensor: {
                            "generated": stats["generated"],
                            "published": stats["published"],
                            "errors": stats["publish_errors"],
                        }
                        for sensor, stats in current_counts.items()
                    }
                elapsed = round(now - started_at, 1)
                print(f"STATUS elapsed_seconds={elapsed} counters={json.dumps(compact)}")
                next_status = now + float(runtime["status_interval_seconds"])

            stop_event.wait(0.25)

        for worker in workers:
            worker.join(timeout=5)

        if stop_reason["value"] == "UNKNOWN":
            stop_reason["value"] = "COUNT_COMPLETED"

    except KeyboardInterrupt:
        request_stop("CTRL_C_FALLBACK")
    except (OSError, ValidationError, KeyError, TypeError, ValueError) as error:
        print(f"NODE_ERROR: {type(error).__name__}: {error}")
        return 5
    finally:
        stop_event.set()
        try:
            client.disconnect()
            client.loop_stop()
        except Exception:
            pass

    print(
        f"NODE_STOPPED node={node['node_id']} "
        f"reason={stop_reason['value']}"
    )
    print(f"SUMMARY {json.dumps(summaries, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
