-- Resolved news, written by services/streaming/postgres_sink.py from
-- news.resolved.v1, and read by the query API (services/api/).
--
-- Derived store: every row comes from a Kafka message and can be written
-- again by replaying the topic. Writes are idempotent on content_hash
-- (INSERT ... ON CONFLICT (content_hash) DO NOTHING), so replaying the
-- topic, or the sink seeing a message twice, never adds a duplicate row.
--
-- Caveat: news.resolved.v1 keeps 7 days of data (kafka/scripts/create-topics.sh),
-- so a full rebuild from Kafka only recovers the last 7 days. This table
-- is the interim read model until news.events.v1 (retained forever) exists.
--
-- On a fresh Postgres volume this runs automatically. On an existing one:
--   docker exec -i cascade-postgres psql -U cascade -d cascade < postgres/init/003_resolved_news.sql

CREATE SCHEMA IF NOT EXISTS cascade;

CREATE TABLE IF NOT EXISTS cascade.resolved_news (
    content_hash       TEXT PRIMARY KEY,            -- unique: the idempotency key
    cluster_id         TEXT NOT NULL,
    primary_isin       TEXT NOT NULL,               -- 'UNRESOLVED' when no company was matched
    mentioned_isins    TEXT[] NOT NULL,
    entity_confidence  DOUBLE PRECISION NOT NULL,
    resolution_method  TEXT NOT NULL,
    title              TEXT NOT NULL,
    body               TEXT NOT NULL,
    published_ts       TIMESTAMPTZ NOT NULL,
    ingested_ts        TIMESTAMPTZ NOT NULL,
    event_ts           TIMESTAMPTZ,
    written_ts         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Serves GET /companies/{isin}/news, newest first, keyset-paginated:
--   WHERE primary_isin = $1
--     AND (published_ts, content_hash) is "after" the cursor
--   ORDER BY published_ts DESC, content_hash ASC
-- Column order matters:
--   1. primary_isin: the equality filter goes first, so all of one
--      company's rows sit together in the index.
--   2. published_ts DESC: within that company, rows are already in the
--      order the API returns them, so Postgres reads the first N entries
--      and stops; no sort step.
--   3. content_hash: breaks ties between articles with the same
--      published_ts, so the cursor points at exactly one row and no item
--      is skipped or repeated between pages.
CREATE INDEX IF NOT EXISTS idx_resolved_news_isin_published
    ON cascade.resolved_news (primary_isin, published_ts DESC, content_hash);

-- Serves GET /news (newest resolved news across all companies). Partial
-- index: unresolved rows are never served by /news, so they're left out.
CREATE INDEX IF NOT EXISTS idx_resolved_news_published
    ON cascade.resolved_news (published_ts DESC, content_hash)
    WHERE primary_isin <> 'UNRESOLVED';
