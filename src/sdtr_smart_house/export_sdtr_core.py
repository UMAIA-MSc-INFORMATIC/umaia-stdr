#!/usr/bin/env python3
"""Export official SDTR CORE experiments from SQLite to uploadable CSV files.

No third-party dependencies. Read-only database connection. Does not alter data.
Exports all columns of metrics and producer_summaries, preserving raw values.
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

OFFICIAL_ID = re.compile(r"^CORE-T(0[1-8])-REP(0[1-5])$")
TABLES = ("metrics", "producer_summaries")


def export_table(db: sqlite3.Connection, table: str, output: Path) -> int:
    columns = [row[1] for row in db.execute(f'PRAGMA table_info("{table}")')]
    if not columns:
        raise RuntimeError(f"Required table not found: {table}")
    if "experiment_id" not in columns:
        raise RuntimeError(f"Table {table} has no experiment_id column")
    sql = f'SELECT * FROM "{table}" WHERE experiment_id LIKE ? ORDER BY experiment_id'
    cursor = db.execute(sql, ("CORE-T%-REP%",))
    count = 0
    with output.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        for row in cursor:
            if not OFFICIAL_ID.fullmatch(str(row[columns.index("experiment_id")])):
                continue
            writer.writerow(row)
            count += 1
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Export only the 40 official SDTR CORE runs")
    parser.add_argument("--database", default="data/experiments.sqlite", help="SQLite database path")
    parser.add_argument("--output", default="data/core_export", help="Output directory for CSVs")
    args = parser.parse_args()
    database = Path(args.database).resolve()
    if not database.is_file():
        parser.error(f"Database does not exist: {database}")
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)

    # Use a plain filesystem path: SQLite URI handling can fail on mapped Windows drives.
    # query_only prevents accidental writes through this connection.
    db = sqlite3.connect(str(database), timeout=30)
    try:
        db.execute("PRAGMA query_only=ON")
        table_counts = {}
        for table in TABLES:
            filename = f"SDTR_CORE_{table}.csv"
            table_counts[table] = export_table(db, table, output / filename)
            print(f"EXPORTED {filename}: {table_counts[table]} rows")

        ids = sorted(set(
            str(row[0]) for row in db.execute(
                "SELECT experiment_id FROM metrics WHERE experiment_id LIKE 'CORE-T%-REP%' "
                "UNION SELECT experiment_id FROM producer_summaries WHERE experiment_id LIKE 'CORE-T%-REP%'"
            ) if OFFICIAL_ID.fullmatch(str(row[0]))
        ))
        expected = [f"CORE-T{scenario:02d}-REP{rep:02d}" for scenario in range(1, 9) for rep in range(1, 6)]
        missing = [name for name in expected if name not in ids]
        counts_by_run = {}
        for experiment_id in ids:
            counts_by_run[experiment_id] = {
                "metrics": db.execute("SELECT COUNT(*) FROM metrics WHERE experiment_id=?", (experiment_id,)).fetchone()[0],
                "producer_summaries": db.execute("SELECT COUNT(*) FROM producer_summaries WHERE experiment_id=?", (experiment_id,)).fetchone()[0],
            }
        manifest = {
            "exported_at_utc": datetime.now(timezone.utc).isoformat(),
            "scope": "Official CORE experiments only; CORE-T01-REP01 through CORE-T08-REP05",
            "source_database_filename": database.name,
            "official_experiments_found": len(ids),
            "expected_experiments": 40,
            "missing_experiments": missing,
            "table_row_counts": table_counts,
            "per_experiment": counts_by_run,
            "note": "Raw columns preserved. No aggregation, latency filtering, or synthetic values applied.",
        }
        manifest_path = output / "SDTR_CORE_export_manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"EXPERIMENTS: {len(ids)}/40")
        print(f"MISSING: {len(missing)}")
        print(f"MANIFEST: {manifest_path.name}")
        print(f"OUTPUT: {output}")
    finally:
        db.close()


if __name__ == "__main__":
    main()
