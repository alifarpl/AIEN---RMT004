CREATE SCHEMA IF NOT EXISTS ops;

-- One row per pipeline run: "which run processed the data?"
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    pipeline_run_id TEXT PRIMARY KEY,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ,
    status          TEXT NOT NULL DEFAULT 'running',  -- running | success | failed | partial
    failed_stage    TEXT,
    error_message   TEXT
);

-- One row per stage per run: "which stage failed? how many records read, accepted, rejected?"
CREATE TABLE IF NOT EXISTS ops.stage_runs (
    pipeline_run_id  TEXT NOT NULL REFERENCES ops.pipeline_runs (pipeline_run_id),
    stage            TEXT NOT NULL,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    status           TEXT NOT NULL DEFAULT 'running',
    records_read     INTEGER,
    records_accepted INTEGER,
    records_rejected INTEGER,
    error_message    TEXT,
    PRIMARY KEY (pipeline_run_id, stage)
);

-- One row per quality check per run: "which quality check failed?"
CREATE TABLE IF NOT EXISTS ops.quality_checks (
    pipeline_run_id TEXT NOT NULL REFERENCES ops.pipeline_runs (pipeline_run_id),
    check_name      TEXT NOT NULL,
    layer           TEXT NOT NULL,
    failed_rows     INTEGER NOT NULL,
    passed          BOOLEAN NOT NULL,
    severity        TEXT NOT NULL DEFAULT 'error',  -- error stops the run; warning is only recorded
    checked_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (pipeline_run_id, check_name)
);