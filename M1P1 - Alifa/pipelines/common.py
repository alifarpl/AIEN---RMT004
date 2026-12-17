"""Shared helpers: database connection, paths and ops logging."""
# Every step imports this file. 
# The key piece is stage(): wrap a step's work in it, and it writes a running row, 
# then either success with the record counts or failed with the error. 
# The error is still raised afterwards, so Airflow marks the task red too.

# This changes how Python handles type annotations.
from __future__ import annotations
# This imports a Python utility that lets you create your own context managers.
from contextlib import contextmanager
# reuse the functions from shared.db
from shared.db import PROJECT_ROOT, apply_sql_file, connect

RAW_DIR = PROJECT_ROOT / "data" / "raw"
SCHEMA_DIR = PROJECT_ROOT / "database" / "schemas"

# establishes a connection to your local PostgreSQL database.
def get_connection():
    """Always the LOCAL database: Bronze and Silver must never go to Neon."""
    conn = connect("local") # connect to local database
    conn.execute("SET TIME ZONE 'UTC'") #Executes an SQL command to set the database session’s timezone to UTC.
    return conn

# helper function for queries that return exactly one value
# use when we need a single number from database
# ex: number of cust.omers, number of orders, etc.
def scalar(conn, sql: str, params=None):
    return conn.execute(sql, params).fetchone()[0]


def start_run(run_id: str) -> None:
    with get_connection() as conn:
        apply_sql_file(conn, SCHEMA_DIR / "ops.sql")
        conn.execute(
            "INSERT INTO ops.pipeline_runs (pipeline_run_id) VALUES (%s) "
            "ON CONFLICT (pipeline_run_id) DO UPDATE SET status = 'running', "
            "finished_at = NULL, failed_stage = NULL, error_message = NULL",
            (run_id,),
        )


def finish_run(run_id: str, status: str, failed_stage: str | None = None, error: str | None = None) -> None:
    with get_connection() as conn:
        conn.execute(
            "UPDATE ops.pipeline_runs SET finished_at = now(), status = %s, "
            "failed_stage = %s, error_message = %s WHERE pipeline_run_id = %s",
            (status, failed_stage, error, run_id),
        )


@contextmanager
def stage(run_id: str, name: str):
    """Log one stage to ops.stage_runs. The body fills `counts`; errors are recorded, then re-raised."""
    counts = {"read": None, "accepted": None, "rejected": None}
    with get_connection() as conn:
        conn.execute(
            "INSERT INTO ops.stage_runs (pipeline_run_id, stage) VALUES (%s, %s) "
            "ON CONFLICT (pipeline_run_id, stage) DO UPDATE SET started_at = now(), "
            "finished_at = NULL, status = 'running', error_message = NULL",
            (run_id, name),
        )
    try:
        yield counts
    except Exception as exc:
        with get_connection() as conn:
            conn.execute(
                "UPDATE ops.stage_runs SET finished_at = now(), status = 'failed', error_message = %s "
                "WHERE pipeline_run_id = %s AND stage = %s",
                (str(exc)[:2000], run_id, name),
            )
        finish_run(run_id, "failed", name, str(exc)[:2000])
        raise
    with get_connection() as conn:
        conn.execute(
            "UPDATE ops.stage_runs SET finished_at = now(), status = 'success', records_read = %s, "
            "records_accepted = %s, records_rejected = %s WHERE pipeline_run_id = %s AND stage = %s",
            (counts["read"], counts["accepted"], counts["rejected"], run_id, name),
        )


def initialize_schemas(run_id: str) -> None:
    """Create every schema and table. Safe to rerun: all files use IF NOT EXISTS."""
    with stage(run_id, "initialize_schemas"):
        with get_connection() as conn:
            for name in ("ops.sql", "bronze.sql", "silver.sql", "gold.sql"):
                apply_sql_file(conn, SCHEMA_DIR / name)