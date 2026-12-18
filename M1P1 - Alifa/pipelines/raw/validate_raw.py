"""Step 1: the three raw checks before anything is loaded."""
# The source contract is a dictionary of every file and the fields each record must have

from __future__ import annotations

import csv
import hashlib
import json

from pipelines.common import RAW_DIR, stage

# Source contract: the fields every record of each file must have.
SOURCE_CONTRACT: dict[str, list[str]] = {
    "operational/customers.json": ["customer_id", "city_id", "customer_segment", "created_at_utc", "source_row_id"],
    "operational/customer_profiles.json": ["customer_id", "city_id", "customer_segment", "valid_from_utc", "valid_to_utc", "source_row_id"],
    "operational/customer_addresses.json": ["address_id", "customer_id", "city_id", "valid_from_utc", "valid_to_utc", "source_row_id"],
    "operational/products.json": ["product_id", "product_name", "sku", "unit_price", "source_row_id"],
    "operational/product_categories.json": ["product_id", "category_id", "category_name", "valid_from_utc", "valid_to_utc", "source_row_id"],
    "operational/stores.json": ["store_id", "store_name", "city_id", "location_type", "source_row_id"],
    "operational/sales_channels.json": ["channel_id", "channel_name", "source_row_id"],
    "operational/promotions.json": ["promotion_id", "promotion_code", "promotion_type", "discount_rate", "start_date", "end_date", "source_row_id"],
    "operational/orders.json": ["order_id", "customer_id", "ordered_at_utc", "updated_at_utc", "sales_channel", "store_id", "status", "shipping_revenue", "source_row_id"],
    "operational/order_items.json": ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "item_discount_amount", "source_row_id"],
    "operational/order_promotions.json": ["order_id", "promotion_id", "discount_amount", "source_row_id"],
    "events/payment_events.json": ["event_id", "event_type", "occurred_at_utc", "ingested_at_utc", "payload"],
    "events/refund_events.json": ["event_id", "event_type", "occurred_at_utc", "ingested_at_utc", "payload"],
    "events/return_events.json": ["event_id", "event_type", "occurred_at_utc", "ingested_at_utc", "payload"],
    "events/support_events.json": ["event_id", "event_type", "occurred_at_utc", "ingested_at_utc", "payload"],
    "events/web_events.json": ["event_id", "event_type", "occurred_at_utc", "ingested_at_utc", "payload"],
    "inventory/inventory_snapshots.csv": ["product_id", "location_id", "snapshot_date", "available_quantity", "reserved_quantity", "unit_cost"],
    "reference/campaign_spend.csv": ["spend_date", "campaign_id", "channel", "spend_amount"],
    "reference/city_reference.json": ["city_id", "city_name", "country"],
}

# Read one raw file as a list of dicts (JSON array or CSV with a header)
def read_records(relative_path: str) -> list[dict]:
    path = RAW_DIR / relative_path
    if path.suffix == ".csv":
        with path.open(newline="", encoding="utf-8") as handle:
            return list(csv.DictReader(handle))
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError(f"{relative_path}: expected a JSON array of records")
    return data


def manifest_entries() -> dict[str, dict]:
    """Return {relative path: entry}. Adapt this if your manifest.json is shaped differently."""
    manifest = json.loads((RAW_DIR / "manifest.json").read_text(encoding="utf-8"))
    entries = manifest.get("files", manifest) if isinstance(manifest, dict) else manifest
    if isinstance(entries, dict):  # {"orders.json": {...}} style
        return {k: (v if isinstance(v, dict) else {}) for k, v in entries.items()}
    return {e["path"]: e for e in entries}


def validate_raw(run_id: str) -> None:
    with stage(run_id, "validate_raw") as counts:
        problems: list[str] = []
        listed = manifest_entries() if (RAW_DIR / "manifest.json").exists() else {}

        # Check 1: every file listed in the manifest or the contract exists.
        for rel in sorted(set(listed) | set(SOURCE_CONTRACT)):
            if not (RAW_DIR / rel).is_file():
                problems.append(f"missing file: {rel}")
            elif listed.get(rel, {}).get("sha256"):
                digest = hashlib.sha256((RAW_DIR / rel).read_bytes()).hexdigest()
                if digest != listed[rel]["sha256"]:
                    problems.append(f"checksum mismatch: {rel}")

        total = 0
        for rel, required in SOURCE_CONTRACT.items():
            if not (RAW_DIR / rel).is_file():
                continue
            # Check 2: the file can be read.
            try:
                records = read_records(rel)
            except Exception as exc:
                problems.append(f"unreadable: {rel} ({exc})")
                continue
            total += len(records)
            # Check 3: every record has every contract field.
            for line, record in enumerate(records, start=1):
                missing = [f for f in required if f not in record]
                if missing:
                    problems.append(f"{rel} record {line}: missing {missing}")
                    break  # one example per file is enough

        counts["read"] = total
        if problems:
            raise ValueError("raw validation failed:\n" + "\n".join(problems))
        counts["accepted"] = total
        counts["rejected"] = 0