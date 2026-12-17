CREATE SCHEMA IF NOT EXISTS bronze;

-- One table for every source: the record exactly as received plus proof of where it came from.
CREATE TABLE IF NOT EXISTS bronze.raw_records (
    bronze_id         BIGSERIAL PRIMARY KEY,
    source_name       TEXT NOT NULL,          -- e.g. 'orders', 'payment_events'
    source_file       TEXT NOT NULL,          -- e.g. 'operational/orders.json'
    source_row_number INTEGER NOT NULL,       -- 1-based position in the file
    source_record_id  TEXT,                   -- source_row_id, event_id or a CSV key
    payload           JSONB NOT NULL,         -- never edited
    record_checksum   TEXT NOT NULL,          -- sha256 of the payload
    pipeline_run_id   TEXT NOT NULL,          -- run that first loaded it
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_file, source_row_number, record_checksum)
);

CREATE INDEX IF NOT EXISTS raw_records_source_name_idx ON bronze.raw_records (source_name);