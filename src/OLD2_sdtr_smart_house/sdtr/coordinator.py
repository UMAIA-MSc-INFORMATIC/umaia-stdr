"""SDTR experiment Coordinator: MQTT readiness barrier, scheduling and summaries.

The Coordinator is not in the telemetry path. Producer summaries are validated
and persisted after the measurement window, without affecting measured latency.
"""
from __future__ import annotations

import argparse
import json
import queue
import time
from datetime import datetime, timedelta, timezone

from .bus import make_bus
from .config import load
from .contracts import ProducerSummary
from .coordination_protocol import (
    ABORT, CONFIG, START, common_fields, fingerprint, parse, utc,
)
from .storage import Repository


def run(config, bus, ready_timeout=None):
    """Coordinate one configured experiment and persist all producer summaries."""
    exp = config["experiment_model"]
    experiment = exp.model_dump(mode="json")
    experiment_id = exp.experiment_id
    fields = common_fields(experiment)
    expected_hash = fingerprint(fields)
    settings = config.get("coordination", {})
    required = set(exp.required_nodes)
    events = queue.Queue()

    def receive(topic, payload):
        events.put((topic, payload))

    bus.subscribe("sdtr/nodes/+/status", receive, qos=1)
    bus.subscribe("sdtr/nodes/+/summary", receive, qos=1)

    bus.publish(
        CONFIG,
        json.dumps({
            "schema_version": "1.0",
            "experiment_id": experiment_id,
            "configuration_hash": expected_hash,
            "common": fields,
            "issued_at_utc": utc(),
        }),
        qos=1,
        retain=True,
    )
    print(f"CONFIG_PUBLISHED experiment={experiment_id} hash={expected_hash[:12]}", flush=True)

    ready = set()
    deadline = time.monotonic() + float(
        ready_timeout if ready_timeout is not None else settings.get("ready_timeout_seconds", 60)
    )
    while time.monotonic() < deadline and ready != required:
        try:
            topic, raw = events.get(timeout=min(0.5, max(0.01, deadline - time.monotonic())))
            msg = parse(raw)
        except queue.Empty:
            continue
        except (ValueError, TypeError):
            continue
        if not topic.endswith("/status") or msg.get("experiment_id") != experiment_id:
            continue
        node = msg.get("node_id")
        if node not in required:
            continue
        if msg.get("state") == "ERROR":
            print(f"NODE_ERROR node={node} detail={msg.get('detail')}", flush=True)
            return 2
        if msg.get("state") == "READY" and msg.get("configuration_hash") == expected_hash:
            if node not in ready:
                ready.add(node)
                print(f"NODE_READY node={node} ({len(ready)}/{len(required)})", flush=True)

    if ready != required:
        print(f"READY_TIMEOUT missing={sorted(required - ready)}; START_NOT_SENT", flush=True)
        return 3

    delay = int(settings.get("start_delay_seconds", exp.start_delay_seconds))
    start = datetime.now(timezone.utc) + timedelta(seconds=delay)
    stop = start + timedelta(seconds=exp.duration_seconds)
    bus.publish(
        START,
        json.dumps({
            "schema_version": "1.0",
            "experiment_id": experiment_id,
            "configuration_hash": expected_hash,
            "start_at_utc": start.isoformat(),
            "stop_at_utc": stop.isoformat(),
        }),
        qos=1,
        retain=False,
    )
    print(f"START_SCHEDULED start={start.isoformat()} stop={stop.isoformat()}", flush=True)

    summaries: dict[str, ProducerSummary] = {}
    completed = set()
    wait_until = time.monotonic() + delay + exp.duration_seconds + exp.drain_seconds + 15
    while time.monotonic() < wait_until:
        try:
            topic, raw = events.get(timeout=0.5)
            msg = parse(raw)
        except queue.Empty:
            continue
        except (ValueError, TypeError):
            continue
        if msg.get("experiment_id") != experiment_id:
            continue
        node = msg.get("node_id")
        if node not in required:
            continue
        if topic.endswith("/summary"):
            if msg.get("configuration_hash") != expected_hash:
                print(f"SUMMARY_REJECTED node={node} reason=CONFIGURATION_HASH", flush=True)
                return 6
            try:
                batch = [ProducerSummary.model_validate(item) for item in msg.get("sensors", [])]
            except Exception as error:
                print(f"SUMMARY_REJECTED node={node} reason=SCHEMA error={error}", flush=True)
                return 6
            for item in batch:
                if item.experiment_id != experiment_id:
                    print(f"SUMMARY_REJECTED node={node} reason=FOREIGN_EXPERIMENT", flush=True)
                    return 6
                old = summaries.get(item.sensor_id)
                if old is not None and old != item:
                    print(f"SUMMARY_REJECTED sensor={item.sensor_id} reason=CONFLICT", flush=True)
                    return 6
                summaries[item.sensor_id] = item
            print(f"SUMMARIES_RECEIVED node={node} count={len(batch)}", flush=True)
        elif topic.endswith("/status"):
            if msg.get("state") == "COMPLETED" and msg.get("configuration_hash") == expected_hash:
                if node not in completed:
                    completed.add(node)
                    print(f"NODE_COMPLETED node={node}", flush=True)
            elif msg.get("state") == "ERROR":
                print(f"NODE_ERROR node={node}", flush=True)
                return 4
        if completed == required and datetime.now(timezone.utc) >= stop + timedelta(seconds=exp.drain_seconds):
            break

    if completed != required:
        print(f"INCOMPLETE missing={sorted(required - completed)} summaries={len(summaries)}", flush=True)
        return 5

    # The required 3-node CORE layout has 3 sensors per room, 3 in kitchen,
    # and 5 on Android. Only enforce this when all three standard nodes are used.
    standard_nodes = {"windows-central", "windows-kitchen", "android-room"}
    if required == standard_nodes:
        expected_count = 3 * exp.room_count + 3 + 5
        if len(summaries) != expected_count:
            print(f"INCOMPLETE_SUMMARIES expected={expected_count} received={len(summaries)}", flush=True)
            return 6

    repo = Repository(config["central"]["database_path"])
    try:
        saved = repo.save_producer_summaries(list(summaries.values()))
        persisted = len(repo.producer_summaries(experiment_id))
    except Exception as error:
        print(f"SUMMARY_STORAGE_ERROR {type(error).__name__}: {error}", flush=True)
        return 7
    finally:
        repo.close()

    if persisted != len(summaries):
        print(f"SUMMARY_STORAGE_MISMATCH expected={len(summaries)} stored={persisted}", flush=True)
        return 7
    print(f"PRODUCER_SUMMARIES_STORED experiment={experiment_id} count={persisted}", flush=True)
    print(f"EXPERIMENT_COMPLETED nodes={len(completed)} producer_summaries={len(summaries)}", flush=True)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description="SDTR coordinated experiment")
    parser.add_argument("--config", default="config/core.yaml")
    parser.add_argument("--ready-timeout", type=float)
    args = parser.parse_args(argv)
    config = load(args.config)
    bus = make_bus(config, "windows-central-coordinator")
    try:
        return run(config, bus, args.ready_timeout)
    except KeyboardInterrupt:
        bus.publish(ABORT, json.dumps({"experiment_id": config["experiment_model"].experiment_id}), qos=1, retain=False)
        print("EXPERIMENT_ABORTED", flush=True)
        return 130
    finally:
        bus.close()


if __name__ == "__main__":
    raise SystemExit(main())
