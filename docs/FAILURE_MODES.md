# Failure modes

Failures this system is designed to handle explicitly, and the required
behaviour for each. Chaos testing at least three of these before declaring
any phase involving them "done" is part of the spec, not optional
hardening; results land in the table below as they're run.

| Failure | Required behaviour | Chaos tested? |
|---|---|---|
| Redis down | Degrade, don't stop: dedup falls back to exact-hash matching via Postgres, entity cache falls through to a direct Neo4j read, inference cache simply misses (recompute). | Not yet. Needs the streaming spine (Phase 4) built first. |
| Neo4j down | Buffer in Kafka; consumer lag growing is fine. Entity resolution falls back to the materialized security-master state instead of a live graph read. Messages are never dropped. | Not yet. |
| GPU / KServe unavailable | Consumer lag grows and is visible. The system does not silently fall back to a worse model to keep latency down; it alerts instead. | Not yet. Needs KServe deployed (Phase 6). |
| Kafka broker loss | `min.insync.replicas=2`, replication factor 3. Producers block rather than lose data. | Not applicable to local dev (single-broker Compose setup); needs a multi-broker environment to test meaningfully. |
| Poison message | Three retries with exponential backoff (1s/4s/16s), then DLQ. The partition is never blocked indefinitely by one bad message. | Not yet. |
| Duplicate delivery | Harmless by construction: every sink upserts on `content_hash`. Tested by replaying a partition and confirming no duplicate state. | Not yet. Needs the streaming spine built first; this is also the idempotency test called for in spec section 8.4. |
| Schema change upstream | Fails Schema Registry validation, goes to DLQ, alerts. Never silently coerced into a shape that happens to parse. | Not yet. |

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
