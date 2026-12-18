CREATE SCHEMA IF NOT EXISTS silver;

-- Every Silver table ends with the same lineage columns:
--   bronze_id, source_file, source_row_number, pipeline_run_id

CREATE TABLE IF NOT EXISTS silver.cities (
    city_id TEXT PRIMARY KEY, city_name TEXT, country TEXT,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.sales_channels (
    channel_id TEXT PRIMARY KEY, channel_name TEXT,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.customer_addresses (
    address_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL, city_id TEXT,
    valid_from_utc TIMESTAMPTZ NOT NULL, valid_to_utc TIMESTAMPTZ NOT NULL,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.customers (
    customer_id TEXT PRIMARY KEY, city_id TEXT, customer_segment TEXT, created_at_utc TIMESTAMPTZ,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.customer_profiles (
    customer_id TEXT NOT NULL, city_id TEXT, customer_segment TEXT,
    valid_from_utc TIMESTAMPTZ NOT NULL, valid_to_utc TIMESTAMPTZ NOT NULL,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL,
    PRIMARY KEY (customer_id, valid_from_utc));

CREATE TABLE IF NOT EXISTS silver.products (
    product_id TEXT PRIMARY KEY, product_name TEXT, sku TEXT, unit_price NUMERIC(14, 2),
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.product_categories (
    product_id TEXT NOT NULL, category_id TEXT, category_name TEXT,
    valid_from_utc TIMESTAMPTZ NOT NULL, valid_to_utc TIMESTAMPTZ NOT NULL,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL,
    PRIMARY KEY (product_id, valid_from_utc));

CREATE TABLE IF NOT EXISTS silver.stores (
    store_id TEXT PRIMARY KEY, store_name TEXT, city_id TEXT, location_type TEXT,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.promotions (
    promotion_id TEXT PRIMARY KEY, promotion_code TEXT, promotion_type TEXT, discount_rate NUMERIC(8, 4),
    start_date DATE, end_date DATE,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.orders (
    order_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL, ordered_at_utc TIMESTAMPTZ NOT NULL,
    updated_at_utc TIMESTAMPTZ, sales_channel TEXT NOT NULL, store_id TEXT, status TEXT NOT NULL,
    shipping_revenue NUMERIC(14, 2) NOT NULL,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.order_items (
    order_item_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, product_id TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0), unit_price NUMERIC(14, 2) NOT NULL,
    item_discount_amount NUMERIC(14, 2) NOT NULL,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.order_promotions (
    order_id TEXT NOT NULL, promotion_id TEXT NOT NULL, discount_amount NUMERIC(14, 2) NOT NULL,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL,
    PRIMARY KEY (order_id, promotion_id));

CREATE TABLE IF NOT EXISTS silver.payment_events (
    event_id TEXT PRIMARY KEY, event_type TEXT NOT NULL, occurred_at_utc TIMESTAMPTZ NOT NULL, ingested_at_utc TIMESTAMPTZ NOT NULL,
    payment_id TEXT, order_id TEXT NOT NULL, amount NUMERIC(14, 2),
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.refund_events (
    event_id TEXT PRIMARY KEY, event_type TEXT NOT NULL, occurred_at_utc TIMESTAMPTZ NOT NULL, ingested_at_utc TIMESTAMPTZ NOT NULL,
    refund_id TEXT, order_id TEXT NOT NULL, amount NUMERIC(14, 2),
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.return_events (
    event_id TEXT PRIMARY KEY, event_type TEXT NOT NULL, occurred_at_utc TIMESTAMPTZ NOT NULL, ingested_at_utc TIMESTAMPTZ NOT NULL,
    return_id TEXT, order_id TEXT NOT NULL,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.support_events (
    event_id TEXT PRIMARY KEY, event_type TEXT NOT NULL, occurred_at_utc TIMESTAMPTZ NOT NULL, ingested_at_utc TIMESTAMPTZ NOT NULL,
    ticket_id TEXT, order_id TEXT, customer_id TEXT, reason TEXT,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.web_events (
    event_id TEXT PRIMARY KEY, event_type TEXT NOT NULL, occurred_at_utc TIMESTAMPTZ NOT NULL, ingested_at_utc TIMESTAMPTZ NOT NULL,
    session_id TEXT, order_id TEXT, customer_id TEXT, campaign_id TEXT, channel TEXT,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS silver.inventory_snapshots (
    product_id TEXT NOT NULL, location_id TEXT NOT NULL, snapshot_date DATE NOT NULL,
    available_quantity INTEGER NOT NULL, reserved_quantity INTEGER NOT NULL, unit_cost NUMERIC(14, 2),
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL,
    PRIMARY KEY (product_id, location_id, snapshot_date));

CREATE TABLE IF NOT EXISTS silver.campaign_spend (
    spend_date DATE NOT NULL, campaign_id TEXT NOT NULL, channel TEXT NOT NULL, spend_amount NUMERIC(14, 2) NOT NULL,
    bronze_id BIGINT NOT NULL, source_file TEXT NOT NULL, source_row_number INTEGER NOT NULL, pipeline_run_id TEXT NOT NULL,
    PRIMARY KEY (spend_date, campaign_id, channel));

-- Every Bronze record that did not make it into Silver, with the reason.
CREATE TABLE IF NOT EXISTS silver.rejected_records (
    source_name       TEXT NOT NULL,
    source_record_id  TEXT,
    bronze_id         BIGINT NOT NULL,
    source_file       TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    reason            TEXT NOT NULL,   -- duplicate_key | non_positive_quantity | unknown_product | ...
    payload           JSONB NOT NULL,
    pipeline_run_id   TEXT NOT NULL
);