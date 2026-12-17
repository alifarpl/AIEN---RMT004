"""Step 3: load every raw record into bronze.raw_records, unchanged, with source proof."""
from __future__ import annotations

import hashlib
import json
from pathlib import PurePosixPath

from pipelines.common import get_connection, scalar, stage
from pipelines.raw.validate_raw import SOURCE_CONTRACT, read_records

ID_FIELDS = ("source_row_id", "event_id")  # which field identifies a record, when present


def record_id(source_name: str, record: dict) -> str | None:
    for field in ID_FIELDS:
        if record.get(field):
            return str(record[field])
    if source_name == "inventory_snapshots":
        return f"{record['product_id']}|{record['location_id']}|{record['snapshot_date']}"
    if source_name == "campaign_spend":
        return f"{record['spend_date']}|{record['campaign_id']}|{record['channel']}"
    return record.get("city_id")


def load_bronze(run_id: str) -> None:
    with stage(run_id, "load_bronze") as counts:
        read = inserted = 0
        with get_connection() as conn:
            for rel in SOURCE_CONTRACT:
                source_name = PurePosixPath(rel).stem
                rows = []
                for line, record in enumerate(read_records(rel), start=1):
                    payload = json.dumps(record, sort_keys=True)
                    rows.append((source_name, rel, line, record_id(source_name, record), payload,
                                 hashlib.sha256(payload.encode()).hexdigest(), run_id))
                read += len(rows)
                before = scalar(conn, "SELECT count(*) FROM bronze.raw_records WHERE source_file = %s", (rel,))
                # Append-only and idempotent: a rerun inserts nothing that is already there.
                for start in range(0, len(rows), 1000):
                    chunk = rows[start:start + 1000]
                    values = ", ".join(["(%s, %s, %s, %s, %s::jsonb, %s, %s)"] * len(chunk))
                    conn.execute(
                        "INSERT INTO bronze.raw_records (source_name, source_file, source_row_number, "
                        "source_record_id, payload, record_checksum, pipeline_run_id) VALUES " + values +
                        " ON CONFLICT (source_file, source_row_number, record_checksum) DO NOTHING",
                        [v for row in chunk for v in row],
                    )
                after = scalar(conn, "SELECT count(*) FROM bronze.raw_records WHERE source_file = %s", (rel,))
                inserted += after - before
        counts["read"], counts["accepted"], counts["rejected"] = read, inserted, 0
        
# to check, run
# uv run python -c "from shared.db import apply_sql_file; from pipelines.common import start_run, get_connection, SCHEMA_DIR; from pipelines.bronze.build_bronze import load_bronze; start_run('b1'); c = get_connection(); apply_sql_file(c, SCHEMA_DIR / 'bronze.sql'); c.commit(); load_bronze('b1')"
# results are written to ops, run the code below to see the result
# docker compose exec postgres psql -U retail -d retail_analytics -c "select stage, status, records_read, records_accepted from ops.stage_runs where pipeline_run_id='b1'"