-- Postgres owns the audit log, review decisions, and the golden set.
-- It is a derived store: everything here except review decisions and
-- golden set labels can be rebuilt by replaying news.events.v1.
-- See docs/ARCHITECTURE.md section 7.

CREATE SCHEMA IF NOT EXISTS cascade;

-- One row per event, written by the Postgres sink consuming news.events.v1.
-- This is the audit trail: what did the system emit, and when.
CREATE TABLE IF NOT EXISTS cascade.event_audit_log (
    content_hash        TEXT PRIMARY KEY,
    event_id            TEXT NOT NULL UNIQUE,
    primary_isin        TEXT NOT NULL,
    event_type          TEXT NOT NULL,
    sentiment           TEXT,
    sentiment_confidence DOUBLE PRECISION,
    confidence          DOUBLE PRECISION NOT NULL,
    entity_confidence   DOUBLE PRECISION NOT NULL,
    extracted_fields    JSONB,
    model_version       TEXT NOT NULL,
    prompt_version      TEXT NOT NULL,
    source_urls         TEXT[] NOT NULL,
    published_ts        TIMESTAMPTZ NOT NULL,
    ingested_ts         TIMESTAMPTZ NOT NULL,
    event_ts            TIMESTAMPTZ,
    written_ts           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_event_audit_log_isin ON cascade.event_audit_log (primary_isin);
CREATE INDEX IF NOT EXISTS idx_event_audit_log_published_ts ON cascade.event_audit_log (published_ts);

-- Second-order impacts, mirrored from news.impacts.v1 for audit and for
-- computing impact propagation precision@10 against the golden set.
CREATE TABLE IF NOT EXISTS cascade.impact_audit_log (
    impact_id             TEXT PRIMARY KEY,
    event_id              TEXT NOT NULL REFERENCES cascade.event_audit_log (event_id),
    source_isin           TEXT NOT NULL,
    affected_isin         TEXT NOT NULL,
    hops                  INTEGER NOT NULL,
    propagated_confidence DOUBLE PRECISION NOT NULL,
    auto_published         BOOLEAN NOT NULL,
    published_ts           TIMESTAMPTZ NOT NULL,
    written_ts              TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_impact_audit_log_event ON cascade.impact_audit_log (event_id);

-- A review decision made against an item pulled from the rq:* Redis Stream.
-- Feeds P3 (feedback pipeline), which folds accepted corrections back into
-- the golden set.
CREATE TABLE IF NOT EXISTS cascade.review_decision (
    review_id       BIGSERIAL PRIMARY KEY,
    content_hash    TEXT NOT NULL REFERENCES cascade.event_audit_log (content_hash),
    reviewer        TEXT NOT NULL,
    decision        TEXT NOT NULL CHECK (decision IN ('approve', 'reject', 'correct')),
    corrected_fields JSONB,
    notes           TEXT,
    decided_ts       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_review_decision_hash ON cascade.review_decision (content_hash);

-- The golden set: labeled evaluation data, versioned and schema validated
-- in golden_set/ as JSONL, mirrored here so evaluation pipelines can query
-- it relationally. See docs/EVALUATION.md.
CREATE TABLE IF NOT EXISTS cascade.golden_set_item (
    item_id                TEXT PRIMARY KEY,
    source_url              TEXT NOT NULL,
    title                   TEXT NOT NULL,
    body                    TEXT NOT NULL,
    expected_sentiment      TEXT,
    expected_isin           TEXT,
    expected_event_type     TEXT,
    expected_amounts        JSONB,
    materiality_flag         BOOLEAN,
    expected_propagation_targets JSONB,
    is_locked_test_split      BOOLEAN NOT NULL DEFAULT false,
    labeler                  TEXT NOT NULL,
    labeled_ts                TIMESTAMPTZ NOT NULL,
    imported_ts               TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_golden_set_locked_split ON cascade.golden_set_item (is_locked_test_split);

-- P2 evaluation runs: one row per evaluation pass against the golden set,
-- used to decide promotion and to plot metrics over prompt/model versions.
CREATE TABLE IF NOT EXISTS cascade.evaluation_run (
    run_id              BIGSERIAL PRIMARY KEY,
    model_version        TEXT NOT NULL,
    prompt_version        TEXT NOT NULL,
    tau                   DOUBLE PRECISION,
    s1_macro_f1            DOUBLE PRECISION,
    s2_agreement            DOUBLE PRECISION,
    s2_ece                   DOUBLE PRECISION,
    s3_field_f1               DOUBLE PRECISION,
    e2e_precision_auto_published DOUBLE PRECISION,
    impact_precision_at_10        DOUBLE PRECISION,
    cost_per_1000_articles         DOUBLE PRECISION,
    promoted                        BOOLEAN NOT NULL DEFAULT false,
    triggered_by                     TEXT NOT NULL,
    started_ts                       TIMESTAMPTZ NOT NULL,
    finished_ts                       TIMESTAMPTZ
);
