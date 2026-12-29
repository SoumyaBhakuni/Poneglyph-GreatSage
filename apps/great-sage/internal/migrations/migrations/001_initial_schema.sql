CREATE TABLE IF NOT EXISTS schema_migrations (
    version      TEXT PRIMARY KEY,
    checksum     TEXT NOT NULL,
    applied_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS model_versions (
    id               TEXT PRIMARY KEY,
    provider         TEXT NOT NULL,
    model_name        TEXT NOT NULL,
    model_version     TEXT NOT NULL,
    metadata         JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS prompt_versions (
    id               TEXT PRIMARY KEY,
    purpose          TEXT NOT NULL,
    schema_version   TEXT NOT NULL,
    version          TEXT NOT NULL,
    template_sha256  TEXT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (purpose, schema_version, version)
);

CREATE TABLE IF NOT EXISTS processing_runs (
    id                      TEXT PRIMARY KEY,
    job_id                  TEXT NOT NULL,
    document_id             TEXT NOT NULL,
    dispatch_version        INTEGER NOT NULL,
    attempt                 INTEGER NOT NULL,
    worker_id               TEXT NOT NULL,
    requested_document_type TEXT NOT NULL DEFAULT '',
    status                  TEXT NOT NULL,
    input_sha256            TEXT NOT NULL DEFAULT '',
    model_version_id        TEXT REFERENCES model_versions(id),
    prompt_version_id       TEXT REFERENCES prompt_versions(id),
    result_ref              TEXT NOT NULL DEFAULT '',
    error_code              TEXT NOT NULL DEFAULT '',
    error_message           TEXT NOT NULL DEFAULT '',
    started_at              TIMESTAMPTZ,
    completed_at            TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_id, dispatch_version)
);

CREATE INDEX IF NOT EXISTS idx_processing_runs_status_created
    ON processing_runs (status, created_at DESC);

CREATE TABLE IF NOT EXISTS processing_stage_runs (
    id               TEXT PRIMARY KEY,
    run_id           TEXT NOT NULL REFERENCES processing_runs(id) ON DELETE CASCADE,
    stage            TEXT NOT NULL,
    status           TEXT NOT NULL,
    duration_ms      BIGINT NOT NULL DEFAULT 0,
    error_code       TEXT NOT NULL DEFAULT '',
    error_message    TEXT NOT NULL DEFAULT '',
    started_at       TIMESTAMPTZ,
    completed_at     TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, stage)
);

CREATE TABLE IF NOT EXISTS processing_artifacts (
    id               TEXT PRIMARY KEY,
    run_id           TEXT NOT NULL REFERENCES processing_runs(id) ON DELETE CASCADE,
    stage            TEXT NOT NULL,
    page_number      INTEGER,
    artifact_type    TEXT NOT NULL,
    storage_ref      TEXT NOT NULL,
    content_type     TEXT NOT NULL,
    sha256           TEXT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS inbox_events (
    event_id         TEXT PRIMARY KEY,
    event_type       TEXT NOT NULL,
    schema_version   TEXT NOT NULL,
    correlation_id   TEXT NOT NULL DEFAULT '',
    payload_json     JSONB NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at     TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id         TEXT PRIMARY KEY,
    event_type       TEXT NOT NULL,
    schema_version   TEXT NOT NULL,
    aggregate_id     TEXT NOT NULL,
    routing_key      TEXT NOT NULL,
    payload_json     JSONB NOT NULL,
    status           TEXT NOT NULL DEFAULT 'pending',
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at     TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_outbox_events_pending
    ON outbox_events (status, next_attempt_at)
    WHERE status = 'pending';