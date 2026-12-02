"""Centralized SQLite connection configuration."""

import sqlite3
from pathlib import Path

from .core import load


def create_connection(database_path=None, check_same_thread=False):
    config = load("config/core.yaml")

    if database_path is None:
        database_path = config["central"]["database_path"]

    settings = config["central"]["sqlite"]

    timeout_ms = int(settings["busy_timeout_ms"])
    journal_mode = settings["journal_mode"].upper()
    synchronous = settings["synchronous"].upper()

    if journal_mode not in ("WAL", "DELETE"):
        raise ValueError("Unsupported SQLite journal mode")

    if synchronous not in ("OFF", "NORMAL", "FULL"):
        raise ValueError("Unsupported SQLite synchronous mode")

    if timeout_ms < 0:
        raise ValueError("busy_timeout_ms cannot be negative")

    Path(database_path).parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    connection = sqlite3.connect(
        database_path,
        timeout=timeout_ms / 1000,
        check_same_thread=check_same_thread,
    )

    try:
        connection.execute(
            f"PRAGMA busy_timeout={timeout_ms}"
        )

        connection.execute(
            f"PRAGMA journal_mode={journal_mode}"
        )

        connection.execute(
            f"PRAGMA synchronous={synchronous}"
        )

        return connection

    except Exception:
        connection.close()
        raise