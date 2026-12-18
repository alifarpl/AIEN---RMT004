"""Step 5: the quality gate between Silver and Gold.

Each check is a query that returns the number of bad rows. Zero means pass.
Every result is written to ops.quality_checks; any failure stops the pipeline.
"""
from __future__ import annotations

from pipelines.common import get_connection, scalar, stage
from pipelines.silver.build_silver import TABLES


def duplicate_key_check(table: str, key: str) -> str:
    return f"SELECT count(*) FROM (SELECT {key} FROM silver.{table} GROUP BY {key} HAVING count(*) > 1) d"


def silver_checks() -> dict[str, str]:
    checks = {}
    # Instructor check 1: keys that survived dedup are unique.
    for spec in TABLES:
        checks[f"unique_key__{spec['table']}"] = duplicate_key_check(spec["table"], spec["key"])
    # Instructor check 2: accepted quantities are never negative (or zero).
    checks["accepted_quantity_positive"] = "SELECT count(*) FROM silver.order_items WHERE quantity <= 0"
    # Every Bronze row is either accepted or rejected, never lost.
    for spec in TABLES:
        checks[f"row_accounting__{spec['table']}"] = f"""
            SELECT abs((SELECT count(*) FROM bronze.raw_records WHERE source_name = '{spec['source']}')
                     - (SELECT count(*) FROM silver.{spec['table']})
                     - (SELECT count(*) FROM silver.rejected_records WHERE source_name = '{spec['source']}'))"""
    # Children point at parents that exist.
    checks["items_have_orders"] = (
        "SELECT count(*) FROM silver.order_items i LEFT JOIN silver.orders o USING (order_id) WHERE o.order_id IS NULL")
    checks["payments_have_orders"] = (
        "SELECT count(*) FROM silver.payment_events p LEFT JOIN silver.orders o USING (order_id) WHERE o.order_id IS NULL")
    # Codes point at a known value in the reference lists.
    checks["customers_have_known_city"] = (
        "SELECT count(*) FROM silver.customers WHERE city_id IS NOT NULL AND city_id NOT IN (SELECT city_id FROM silver.cities)")
    checks["stores_have_known_city"] = (
        "SELECT count(*) FROM silver.stores WHERE city_id IS NOT NULL AND city_id NOT IN (SELECT city_id FROM silver.cities)")
    checks["orders_have_known_channel"] = (
        "SELECT count(*) FROM silver.orders WHERE sales_channel NOT IN (SELECT channel_id FROM silver.sales_channels)")
    return checks


def run_checks(run_id: str, layer: str, checks: dict[str, str], severity: str = "error") -> list[str]:
    """Run every check, record each result in ops.quality_checks, return the names that failed."""
    failed = []
    with get_connection() as conn:
        for name, sql in checks.items():
            bad_rows = int(scalar(conn, sql))
            conn.execute(
                "INSERT INTO ops.quality_checks (pipeline_run_id, check_name, layer, failed_rows, passed, severity) "
                "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (pipeline_run_id, check_name) DO UPDATE SET "
                "failed_rows = EXCLUDED.failed_rows, passed = EXCLUDED.passed, checked_at = now()",
                (run_id, name, layer, bad_rows, bad_rows == 0, severity),
            )
            if bad_rows:
                failed.append(f"{name} ({bad_rows} rows)")
    return failed


def quality_gate(run_id: str) -> None:
    with stage(run_id, "quality_gate") as counts:
        checks = silver_checks()
        failed = run_checks(run_id, "silver", checks)
        counts["read"], counts["accepted"], counts["rejected"] = len(checks), len(checks) - len(failed), len(failed)
        if failed:
            raise ValueError("quality gate failed: " + ", ".join(failed))