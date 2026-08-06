-- Table for the Cloudflare free-tier deployment's first vertical slice
-- (see docs/DEPLOYMENT.md). This is deliberately NOT the same table as
-- cascade.event_audit_log in 001_schema.sql: that table's schema matches
-- the full cascade's output (event_type, materiality, LLM-extracted
-- fields, prompt_version) and this slice doesn't produce any of that yet
-- -- it only runs dedup, entity resolution, and sentiment classification.
-- Forcing placeholder values into the real audit log table to satisfy its
-- NOT NULL columns would make that table lie about what actually ran.
--
-- Once S2/S3 extraction exists in the Cloudflare deployment, this table
-- gets retired in favor of writing directly into cascade.event_audit_log.
--
-- This file targets Neon (the Cloudflare deployment's Postgres), not the
-- local docker-compose Postgres. Apply it via the Neon SQL editor or
-- `psql "$NEON_CONNECTION_STRING" -f postgres/init/002_cloudflare_sentiment_slice.sql`.

CREATE SCHEMA IF NOT EXISTS cascade;

CREATE TABLE IF NOT EXISTS cascade.sentiment_pipeline_run (
    content_hash              TEXT PRIMARY KEY,
    source                    TEXT NOT NULL,
    url                       TEXT NOT NULL,
    title                     TEXT NOT NULL,
    resolved_isin             TEXT,
    entity_confidence         DOUBLE PRECISION NOT NULL,
    entity_resolution_method  TEXT NOT NULL,
    sentiment_label           TEXT,
    sentiment_score           DOUBLE PRECISION,
    model_version             TEXT NOT NULL,
    published_ts              TIMESTAMPTZ NOT NULL,
    ingested_ts               TIMESTAMPTZ NOT NULL,
    written_ts                TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_sentiment_pipeline_run_isin ON cascade.sentiment_pipeline_run (resolved_isin);
CREATE INDEX IF NOT EXISTS idx_sentiment_pipeline_run_published_ts ON cascade.sentiment_pipeline_run (published_ts);
