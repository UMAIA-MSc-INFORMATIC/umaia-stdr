"""SQLite persistence for processed metrics and producer summaries.

Temporal measurements are completed before they reach this module.
The Collector writes metrics asynchronously in batches; producer summaries
are written independently by the Coordinator after receipt over MQTT.
"""

import queue
import sqlite3
import threading
import time
from pathlib import Path

from .contracts import ProducerSummary
from .database import create_connection

class Repository:
    """Thread-safe SQLite repository for metrics and producer summaries."""

    def __init__(self, path):
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = create_connection(database_path=path, check_same_thread=False)
        self.lock = threading.Lock()

        # Preserve the existing metrics schema for backwards compatibility.
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                experiment_id TEXT NOT NULL,
                message_id TEXT NOT NULL,
                node_id TEXT,
                room_id TEXT,
                sensor_id TEXT,
                sensor_type TEXT,
                sequence_number INTEGER,
                generated_at_utc TEXT,
                received_at_utc TEXT,
                processed_at_utc TEXT,
                latency_ms REAL,
                deadline_ms INTEGER,
                deadline_met INTEGER,
                duplicate INTEGER,
                operationally_accepted INTEGER,
                configured_qos INTEGER,
                degradation_profile TEXT,
                clock_anomaly INTEGER,
                UNIQUE(experiment_id, message_id, duplicate)
            )"""
        )
        self.db.execute(
            """CREATE INDEX IF NOT EXISTS idx_metric_exp_sensor
               ON metrics(experiment_id, sensor_id)"""
        )
        # Idempotent migration: also works on an existing experiment database.
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS producer_summaries (
                experiment_id TEXT NOT NULL,
                sensor_id TEXT NOT NULL,
                generated_count INTEGER NOT NULL,
                publish_attempt_count INTEGER NOT NULL,
                published_count INTEGER NOT NULL,
                simulated_drop_count INTEGER NOT NULL,
                publish_error_count INTEGER NOT NULL,
                first_sequence_number INTEGER,
                last_sequence_number INTEGER,
                PRIMARY KEY (experiment_id, sensor_id)
            )"""
        )
        self.db.commit()

    def save_many(self, items):
        """Persist processed metrics in a batch, outside the measured path."""
        rows = [
            (
                m.experiment_id, m.message_id, m.node_id, m.room_id,
                m.sensor_id, m.sensor_type, m.sequence_number,
                m.generated_at_utc.isoformat(),
                m.received_at_utc.isoformat(),
                m.processed_at_utc.isoformat(),
                m.latency_ms, m.deadline_ms, int(m.deadline_met),
                int(m.duplicate), int(m.operationally_accepted),
                m.configured_qos, m.degradation_profile, int(m.clock_anomaly),
            )
            for m in items
        ]
        with self.lock:
            with self.db:
                self.db.executemany(
                    """INSERT OR IGNORE INTO metrics (
                        experiment_id, message_id, node_id, room_id,
                        sensor_id, sensor_type, sequence_number,
                        generated_at_utc, received_at_utc, processed_at_utc,
                        latency_ms, deadline_ms, deadline_met, duplicate,
                        operationally_accepted, configured_qos,
                        degradation_profile, clock_anomaly
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    rows,
                )

    def count(self, experiment):
        """Count persisted metric rows for one experiment."""
        with self.lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM metrics WHERE experiment_id=?",
                (experiment,),
            ).fetchone()[0]

    def summary(self, experiment):
        """Return the existing per-sensor-type metric aggregation."""
        with self.lock:
            return self.db.execute(
                """SELECT sensor_type, COUNT(*), ROUND(AVG(latency_ms),3),
                          SUM(deadline_met), SUM(duplicate), SUM(clock_anomaly)
                   FROM metrics WHERE experiment_id=? GROUP BY sensor_type""",
                (experiment,),
            ).fetchall()

    def save_producer_summaries(self, summaries):
        """Validate and atomically save producer summaries.

        Accepts dictionaries or ProducerSummary instances. Repeating an
        identical summary is harmless; a conflicting summary raises ValueError
        and rolls back the whole batch. Existing metrics are never modified.
        Returns the number of summaries accepted (including identical repeats).
        """
        validated = [ProducerSummary.model_validate(item) for item in summaries]
        rows = [
            (
                item.experiment_id,
                item.sensor_id,
                item.generated_count,
                item.publish_attempt_count,
                item.published_count,
                item.simulated_drop_count,
                item.publish_error_count,
                item.first_sequence_number,
                item.last_sequence_number,
            )
            for item in validated
        ]

        with self.lock:
            with self.db:
                for row in rows:
                    existing = self.db.execute(
                        """SELECT experiment_id, sensor_id, generated_count,
                                  publish_attempt_count, published_count,
                                  simulated_drop_count, publish_error_count,
                                  first_sequence_number, last_sequence_number
                           FROM producer_summaries
                           WHERE experiment_id=? AND sensor_id=?""",
                        row[:2],
                    ).fetchone()
                    if existing is not None:
                        if tuple(existing) != row:
                            raise ValueError(
                                f"Conflicting ProducerSummary for {row[0]} / {row[1]}"
                            )
                        continue
                    self.db.execute(
                        """INSERT INTO producer_summaries (
                            experiment_id, sensor_id, generated_count,
                            publish_attempt_count, published_count,
                            simulated_drop_count, publish_error_count,
                            first_sequence_number, last_sequence_number
                        ) VALUES (?,?,?,?,?,?,?,?,?)""",
                        row,
                    )
        return len(rows)

    def producer_summaries(self, experiment):
        """Return persisted producer counters for one experiment."""
        with self.lock:
            return self.db.execute(
                """SELECT experiment_id, sensor_id, generated_count,
                          publish_attempt_count, published_count,
                          simulated_drop_count, publish_error_count,
                          first_sequence_number, last_sequence_number
                   FROM producer_summaries
                   WHERE experiment_id=? ORDER BY sensor_id""",
                (experiment,),
            ).fetchall()

    def close(self):
        """Close the SQLite connection after all collectors have stopped."""
        with self.lock:
            self.db.close()


class Collector:
    """Background batch writer, preserving the original public interface."""

    def __init__(self, repo, maxsize=10000, batch=100, flush_ms=500):
        self.repo = repo
        self.q = queue.Queue(maxsize)
        self.batch = batch
        self.flush = flush_ms / 1000
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.max_depth = 0

    def start(self):
        self.thread.start()

    def put(self, metric):
        self.q.put(metric, timeout=2)
        self.max_depth = max(self.max_depth, self.q.qsize())

    def _run(self):
        pending = []
        deadline = time.monotonic() + self.flush
        while not self.stop_event.is_set() or not self.q.empty():
            timeout = max(0, deadline - time.monotonic())
            try:
                pending.append(self.q.get(timeout=timeout))
            except queue.Empty:
                pass
            if len(pending) >= self.batch or (pending and time.monotonic() >= deadline):
                self.repo.save_many(pending)
                pending = []
                deadline = time.monotonic() + self.flush
        if pending:
            self.repo.save_many(pending)

    def stop(self):
        self.stop_event.set()
        self.thread.join(timeout=10)
