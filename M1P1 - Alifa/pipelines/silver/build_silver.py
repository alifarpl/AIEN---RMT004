"""Step 4: Bronze -> Silver. Type conversion, UTC normalization, deduplication and rejection.

Each table is described once in TABLES. build_table() turns that description into
one SQL statement that:
  1. casts payload fields to real types (timestamps become timestamptz in UTC),
  2. ranks copies of the same key and keeps rank 1 (deterministic dedup),
  3. sends every other record to silver.rejected_records with a reason.
"""
from __future__ import annotations

import re

from pipelines.common import get_connection, scalar, stage

P = "r.payload"  # shorthand used in the column expressions below


def _valid(raw: str, typ: str) -> str:
    # pg_input_is_valid (PostgreSQL 16+) tests a cast without raising, so one bad value can't stop the run.
    check = f"pg_input_is_valid({raw}, '{typ}')"
    return check + (f" AND {raw} !~* 'nan|inf'" if typ == "numeric" else "")


def cast(field: str, typ: str, base: str = P) -> str:
    """Typed value, or NULL when the text can't be converted (that row is then rejected, see build_table)."""
    raw = f"({base}->>'{field}')"
    return f"(CASE WHEN {_valid(raw, typ)} THEN {raw}::{typ} END)"


def ts(field: str, base: str = P) -> str:
    # timestamptz understands both 'Z' and '+07:00'; the session runs in UTC.
    return cast(field, "timestamptz", base)


def num(field: str, base: str = P) -> str:
    return cast(field, "numeric", base)


def integer(field: str, base: str = P) -> str:
    return cast(field, "integer", base)


def day(field: str, base: str = P) -> str:
    return cast(field, "date", base)


INVALID_REASON = {"numeric": "invalid_numeric", "integer": "invalid_integer",
                  "timestamptz": "invalid_timestamp", "date": "invalid_date"}
CAST_RE = re.compile(r"pg_input_is_valid\((\(.+?\)), '(\w+)'\)")


EVENT_COLUMNS = {
    "event_id": f"{P}->>'event_id'",
    "event_type": f"upper({P}->>'event_type')",
    "occurred_at_utc": ts("occurred_at_utc"),
    "ingested_at_utc": ts("ingested_at_utc"),
}
EVENT_ORDER = "ingested_at_utc, source_row_number"
UNKNOWN_ORDER = ("unknown_order", "order_id IS NOT NULL AND order_id NOT IN (SELECT order_id FROM silver.orders)")

# Order matters: parents first, so children can be checked against them.
TABLES: list[dict] = [
    # Reference lists first, so the tables below can be checked against them.
    {"table": "cities", "source": "city_reference", "key": "city_id", "order": "source_row_number",
     "columns": {"city_id": f"upper(trim({P}->>'city_id'))", "city_name": f"{P}->>'city_name'",
                 "country": f"upper({P}->>'country')"}},
    {"table": "sales_channels", "source": "sales_channels", "key": "channel_id", "order": "source_row_number",
     "columns": {"channel_id": f"upper(trim({P}->>'channel_id'))", "channel_name": f"upper(trim({P}->>'channel_name'))"}},
    {"table": "customers", "source": "customers", "key": "customer_id", "order": "source_row_number",
     "columns": {"customer_id": f"{P}->>'customer_id'", "city_id": f"{P}->>'city_id'",
                 "customer_segment": f"lower({P}->>'customer_segment')", "created_at_utc": ts("created_at_utc")}},
    {"table": "customer_profiles", "source": "customer_profiles", "key": "customer_id, valid_from_utc", "order": "source_row_number",
     "columns": {"customer_id": f"{P}->>'customer_id'", "city_id": f"{P}->>'city_id'",
                 "customer_segment": f"lower({P}->>'customer_segment')",
                 "valid_from_utc": ts("valid_from_utc"), "valid_to_utc": ts("valid_to_utc")},
     "reject": [("unknown_customer", "customer_id NOT IN (SELECT customer_id FROM silver.customers)")]},
    {"table": "customer_addresses", "source": "customer_addresses", "key": "address_id", "order": "source_row_number",
     "columns": {"address_id": f"{P}->>'address_id'", "customer_id": f"{P}->>'customer_id'",
                 "city_id": f"upper(trim({P}->>'city_id'))",
                 "valid_from_utc": ts("valid_from_utc"), "valid_to_utc": ts("valid_to_utc")},
     "reject": [("unknown_customer", "customer_id NOT IN (SELECT customer_id FROM silver.customers)"),
                ("unknown_city", "city_id NOT IN (SELECT city_id FROM silver.cities)")]},
    {"table": "products", "source": "products", "key": "product_id", "order": "source_row_number",
     "columns": {"product_id": f"{P}->>'product_id'", "product_name": f"{P}->>'product_name'",
                 "sku": f"{P}->>'sku'", "unit_price": num("unit_price")}},
    {"table": "product_categories", "source": "product_categories", "key": "product_id, valid_from_utc", "order": "source_row_number",
     "columns": {"product_id": f"{P}->>'product_id'", "category_id": f"{P}->>'category_id'",
                 "category_name": f"lower({P}->>'category_name')",
                 "valid_from_utc": ts("valid_from_utc"), "valid_to_utc": ts("valid_to_utc")},
     "reject": [("unknown_product", "product_id NOT IN (SELECT product_id FROM silver.products)")]},
    {"table": "stores", "source": "stores", "key": "store_id", "order": "source_row_number",
     "columns": {"store_id": f"{P}->>'store_id'", "store_name": f"{P}->>'store_name'",
                 "city_id": f"{P}->>'city_id'", "location_type": f"{P}->>'location_type'"}},
    {"table": "promotions", "source": "promotions", "key": "promotion_id", "order": "source_row_number",
     "columns": {"promotion_id": f"{P}->>'promotion_id'", "promotion_code": f"{P}->>'promotion_code'",
                 "promotion_type": f"{P}->>'promotion_type'", "discount_rate": num("discount_rate"),
                 "start_date": day("start_date"), "end_date": day("end_date")}},
    {"table": "orders", "source": "orders", "key": "order_id",
     "order": "updated_at_utc DESC NULLS LAST, source_row_number",  # latest version of the order wins
     "columns": {"order_id": f"{P}->>'order_id'", "customer_id": f"{P}->>'customer_id'",
                 "ordered_at_utc": ts("ordered_at_utc"), "updated_at_utc": ts("updated_at_utc"),
                 "sales_channel": f"upper(trim({P}->>'sales_channel'))", "store_id": f"{P}->>'store_id'",
                 "status": f"upper(trim({P}->>'status'))",
                 "shipping_revenue": f"coalesce({num('shipping_revenue')}, 0)"},
     "reject": [("unknown_customer", "customer_id NOT IN (SELECT customer_id FROM silver.customers)")]},
    {"table": "order_items", "source": "order_items", "key": "order_item_id", "order": "source_row_number",
     "columns": {"order_item_id": f"{P}->>'order_item_id'", "order_id": f"{P}->>'order_id'",
                 "product_id": f"{P}->>'product_id'", "quantity": integer("quantity"),
                 "unit_price": num("unit_price"),
                 "item_discount_amount": f"coalesce({num('item_discount_amount')}, 0)"},
     "reject": [("non_positive_quantity", "quantity <= 0"),
                ("unknown_product", "product_id NOT IN (SELECT product_id FROM silver.products)"),
                ("unknown_order", "order_id NOT IN (SELECT order_id FROM silver.orders)")]},
    {"table": "order_promotions", "source": "order_promotions", "key": "order_id, promotion_id", "order": "source_row_number",
     "columns": {"order_id": f"{P}->>'order_id'", "promotion_id": f"{P}->>'promotion_id'",
                 "discount_amount": num("discount_amount")},
     "reject": [("unknown_order", "order_id NOT IN (SELECT order_id FROM silver.orders)"),
                ("unknown_promotion", "promotion_id NOT IN (SELECT promotion_id FROM silver.promotions)")]},
    {"table": "payment_events", "source": "payment_events", "key": "event_id", "order": EVENT_ORDER,
     "columns": {**EVENT_COLUMNS, "payment_id": f"{P}->'payload'->>'payment_id'",
                 "order_id": f"{P}->'payload'->>'order_id'", "amount": num("amount", f"{P}->'payload'")},
     "reject": [UNKNOWN_ORDER]},
    {"table": "refund_events", "source": "refund_events", "key": "event_id", "order": EVENT_ORDER,
     "columns": {**EVENT_COLUMNS, "refund_id": f"{P}->'payload'->>'refund_id'",
                 "order_id": f"{P}->'payload'->>'order_id'", "amount": num("amount", f"{P}->'payload'")},
     "reject": [UNKNOWN_ORDER]},
    {"table": "return_events", "source": "return_events", "key": "event_id", "order": EVENT_ORDER,
     "columns": {**EVENT_COLUMNS, "return_id": f"{P}->'payload'->>'return_id'",
                 "order_id": f"{P}->'payload'->>'order_id'"},
     "reject": [UNKNOWN_ORDER]},
    {"table": "support_events", "source": "support_events", "key": "event_id", "order": EVENT_ORDER,
     "columns": {**EVENT_COLUMNS, "ticket_id": f"{P}->'payload'->>'ticket_id'",
                 "order_id": f"{P}->'payload'->>'order_id'", "customer_id": f"{P}->'payload'->>'customer_id'",
                 "reason": f"{P}->'payload'->>'reason'"},
     "reject": [UNKNOWN_ORDER]},
    {"table": "web_events", "source": "web_events", "key": "event_id", "order": EVENT_ORDER,
     "columns": {**EVENT_COLUMNS, "session_id": f"{P}->'payload'->>'session_id'",
                 "order_id": f"{P}->'payload'->>'order_id'", "customer_id": f"{P}->'payload'->>'customer_id'",
                 "campaign_id": f"{P}->'payload'->>'campaign_id'", "channel": f"upper({P}->'payload'->>'channel')"},
     "reject": [UNKNOWN_ORDER]},
    {"table": "inventory_snapshots", "source": "inventory_snapshots", "key": "product_id, location_id, snapshot_date",
     "order": "source_row_number",
     "columns": {"product_id": f"{P}->>'product_id'", "location_id": f"{P}->>'location_id'",
                 "snapshot_date": day("snapshot_date"),
                 "available_quantity": integer("available_quantity"),
                 "reserved_quantity": integer("reserved_quantity"),
                 "unit_cost": num("unit_cost")},
     "reject": [("negative_quantity", "available_quantity < 0 OR reserved_quantity < 0"),
                ("unknown_product", "product_id NOT IN (SELECT product_id FROM silver.products)")]},
    {"table": "campaign_spend", "source": "campaign_spend", "key": "spend_date, campaign_id, channel", "order": "source_row_number",
     "columns": {"spend_date": day("spend_date"), "campaign_id": f"{P}->>'campaign_id'",
                 "channel": f"upper({P}->>'channel')", "spend_amount": num("spend_amount")},
     "reject": [("negative_spend", "spend_amount < 0")]},
]


def build_table(spec: dict, run_id: str) -> str:
    cols = list(spec["columns"])
    select_typed = ",\n        ".join(f"{expr} AS {name}" for name, expr in spec["columns"].items())
    reasons = "\n".join(f"            WHEN {cond} THEN '{reason}'" for reason, cond in spec.get("reject", []))
    col_list = ", ".join(cols)
    # A value that is present but can't be converted rejects the row with a reason like invalid_numeric.
    casts = dict.fromkeys(m for expr in spec["columns"].values() for m in CAST_RE.findall(expr))
    invalid = "CASE " + " ".join(f"WHEN {raw} IS NOT NULL AND NOT ({_valid(raw, typ)}) THEN '{INVALID_REASON[typ]}'"
                                 for raw, typ in casts) + " END" if casts else "NULL::text"
    return f"""
WITH typed AS (
    SELECT r.bronze_id, r.source_file, r.source_row_number, r.source_record_id, r.payload,
        {select_typed},
        {invalid} AS invalid_reason
    FROM bronze.raw_records r
    WHERE r.source_name = '{spec["source"]}'
),
ranked AS (
    -- valid rows rank first, so a broken copy never pushes out a good one as a duplicate
    SELECT *, ROW_NUMBER() OVER (PARTITION BY {spec["key"]} ORDER BY (invalid_reason IS NOT NULL), {spec["order"]}) AS rn
    FROM typed
),
classified AS (
    SELECT *,
        CASE
            WHEN invalid_reason IS NOT NULL THEN invalid_reason
            WHEN rn > 1 THEN 'duplicate_key'
{reasons}
        END AS reject_reason
    FROM ranked
),
rejected AS (
    INSERT INTO silver.rejected_records
        (source_name, source_record_id, bronze_id, source_file, source_row_number, reason, payload, pipeline_run_id)
    SELECT '{spec["source"]}', source_record_id, bronze_id, source_file, source_row_number, reject_reason, payload, %s
    FROM classified WHERE reject_reason IS NOT NULL
    RETURNING 1
)
INSERT INTO silver.{spec["table"]} ({col_list}, bronze_id, source_file, source_row_number, pipeline_run_id)
SELECT {col_list}, bronze_id, source_file, source_row_number, %s
FROM classified WHERE reject_reason IS NULL
"""


# The source writes valid_to as 23:59:59, leaving a one-second gap before the next version.
# Make versions touch: each valid_to becomes the next version's valid_from.
CLOSE_GAPS = """
UPDATE silver.{table} t SET valid_to_utc = n.next_from
FROM (SELECT {key}, valid_from_utc,
             LEAD(valid_from_utc) OVER (PARTITION BY {key} ORDER BY valid_from_utc) AS next_from
      FROM silver.{table}) n
WHERE t.{key} = n.{key} AND t.valid_from_utc = n.valid_from_utc AND n.next_from IS NOT NULL
"""


def build_silver(run_id: str) -> None:
    with stage(run_id, "build_silver") as counts:
        with get_connection() as conn:  # one transaction: all of Silver is rebuilt, or none of it
            names = ", ".join(f"silver.{t['table']}" for t in TABLES)
            conn.execute(f"TRUNCATE {names}, silver.rejected_records")
            for spec in TABLES:
                conn.execute(build_table(spec, run_id), (run_id, run_id))
            conn.execute(CLOSE_GAPS.format(table="customer_profiles", key="customer_id"))
            conn.execute(CLOSE_GAPS.format(table="product_categories", key="product_id"))

            sources = tuple(t["source"] for t in TABLES)
            placeholders = ", ".join(["%s"] * len(sources))
            counts["read"] = scalar(conn, f"SELECT count(*) FROM bronze.raw_records WHERE source_name IN ({placeholders})", sources)
            counts["rejected"] = scalar(conn, "SELECT count(*) FROM silver.rejected_records")
            counts["accepted"] = sum(scalar(conn, f"SELECT count(*) FROM silver.{t['table']}") for t in TABLES)