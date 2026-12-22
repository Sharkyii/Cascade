# Failure modes

Failures this system is designed to handle explicitly, the required
behaviour for each, and whether it has been drilled against the real
Compose stack. Drill details are in `docs/RUNBOOK.md`. The local stack is
a single Kafka broker, so broker *replication* (RF=3,
`min.insync.replicas=2`) can't be tested here.

| Failure | Required behaviour | Chaos tested? |
|---|---|---|
| Redis down | Degrade, don't stop: dedup treats every message as new (downstream `ON CONFLICT` still drops exact repeats), entity cache falls through to a direct Neo4j read. | Unit tested (`test_entity_resolution_consumer.py`); not yet drilled live. |
| Neo4j down | Entity resolution keeps running and marks messages `unresolved` (never auto-published). Messages are never dropped. (The spec's fallback to a materialized security-master copy isn't built.) | Yes, 2026-12-22: 20/20 messages came through `unresolved`, no crash; resolution recovered on restart. See `docs/RUNBOOK.md`. |
| Kafka down | Offsets are committed only after output is confirmed, so nothing is lost; consumers rewind and retry with backoff until the broker is back. | Yes, 2026-12-22: Kafka stopped 30s mid-run, 300/300 messages reached Postgres, no duplicates. |
| Postgres down | Sink doesn't commit and waits; nothing is sent to the DLQ for an outage. `/health` returns 503. | Yes, 2026-12-22: 20/20 rows written after restart, 0 DLQ. |
| Poison message | Undecodable or malformed: straight to `<topic>.dlq`. Other errors: three retries (1s/4s/16s), then DLQ. The partition is never blocked by one bad message. | Yes, 2026-12-22: a non-Avro message landed in `news.raw.v1.dlq`, consumer kept going. |
| Duplicate delivery | Harmless by construction: the Postgres sink inserts with `ON CONFLICT (content_hash) DO NOTHING`. | Yes, 2026-12-22: replaying `news.resolved.v1` with a new group inserted 0 rows. |
| Schema change upstream | Fails Avro decoding and goes to the DLQ. Never silently coerced into a shape that happens to parse. (No alerting yet.) | Covered by the poison-message drill. |

## Why Redis and Neo4j failures degrade rather than stop the system

Both of these stores sit behind a cache-and-fallback pattern rather than a
hard dependency, specifically so that a non-source-of-truth outage doesn't
take down ingestion. Kafka is the only thing in this system that ingestion
genuinely cannot proceed without; everything else has a documented, slower
path. The fallback paths above are the concrete form that takes for each
store.

## What's not covered here

This table intentionally does not include failure modes the spec doesn't
call for (a specific cloud provider outage, a specific third-party API
being down beyond the permitted data sources). Adding hypothetical failure
handling beyond this list is scope creep; if a new failure mode turns out
to matter in practice, it gets added here with its required behaviour
before code is written to handle it, not the other way around.
