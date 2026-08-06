# Architecture

This document describes the data flow through Cascade and, for each store,
why it was chosen over the obvious alternative. It reflects the state of the
system at Phase 1 of the build order (local skeleton); sections describing
components that don't exist yet are marked as such.

## Two planes

Cascade has a streaming plane and an orchestration plane, and they are kept
deliberately separate.

The **streaming plane** is Kafka, Redis, and a set of small workers. It
handles live news continuously and is built for low latency. Everything
between a document arriving and an event being published to
`news.events.v1` happens here.

The **orchestration plane** is Kubeflow Pipelines. It handles work that is
scheduled or triggered rather than continuous: backfills, evaluation runs
against the golden set, folding reviewer feedback back into that golden
set, and weekly graph maintenance. KFP never sits in the live inference
path. A pipeline that runs per-message would mean per-message scheduling
overhead and no natural backpressure story; that's what the streaming
plane and consumer lag are for.

## Data flow

```
BSE / NSE / SEBI / IR RSS
        |
        v
  Connector pods  --- Redis: rate-limit tokens, ETag cache (rl:*, fetch:*)
        |
        v
  news.raw.v1  (key: source_id)
        |
        v
  Dedup processor  --- Redis: SimHash band index, seen-set (dd:*)
        |
        v
  news.deduped.v1  (key: cluster_id)
        |
        v
  Entity resolver  --- Redis: alias -> ISIN cache (ent:*), miss -> Neo4j
        |
        v
  news.resolved.v1  (key: primary_isin)
        |
        v
  Inference worker  --- Redis: content-hash -> result cache (inf:*)
        |
        v
  KServe InferenceGraph: FinBERT (S1) -> [skip or] LLM verify (S2) -> LLM extract (S3)
        |
        v
  news.events.v1  (key: primary_isin, compacted, retained forever)
        |
   -----+------+---------------+
   |          |               |
   v          v               v
 Neo4j     Postgres      Alert fanout (Redis pub/sub)
 writer     sink
   |
   v
 Impact propagation (graph traversal)
   |
   v
 news.impacts.v1
   |
   +--- confidence >= gate --> auto-publish
   +--- confidence <  gate --> review queue (Redis Streams) --> golden set
```

**Real as of now**, verified against live data, not just written: BSE and
SEBI connectors (`connectors/bse.py`, `connectors/sebi.py`) fetching their
official RSS feeds and producing real Avro messages into `news.raw.v1`;
the dedup consumer (`services/streaming/dedup_consumer.py`) reading it,
computing SimHash against real Redis `dd:*` state, and producing to
`news.deduped.v1`; the entity resolution consumer
(`services/streaming/entity_resolution_consumer.py`) reading that,
resolving against real Redis `ent:*` cache and Neo4j, and producing to
`news.resolved.v1`. A full run against live BSE/SEBI data resolved real
companies (Reliance, Infosys, TCS) via Neo4j fulltext on first sight and
the Redis cache on repeat sight -- see `docs/RUNBOOK.md`.

**A second, separate lane** exists alongside this one: `social.raw.v1`,
fed by `connectors/social/reddit.py`, for content whose provenance can't
be verified the way a regulatory filing can. It never joins the flow
above -- no dedup, no entity resolution, no path to `news.events.v1`. See
`docs/DATA_SOURCES.md` for why.

**Still not built**: the model cascade, the graph write path from
`news.events.v1` onward, and impact propagation. `news.resolved.v1` is as
far as a real message gets today.

## Why each store was chosen

### Kafka: the backbone and the source of truth

`news.events.v1` is authoritative. Neo4j and Postgres are both derived
views of it and must be fully rebuildable by replaying that topic from
offset zero; Phase 5 builds and tests that rebuild explicitly. This is the
reason the topic is compacted and retained forever rather than expiring
like the upstream topics: losing it means losing the ability to
reconstruct the graph.

Every other topic in the pipeline (`news.raw.v1` through
`news.resolved.v1`) has finite retention, because they're intermediate
representations on the way to an event, not the event itself.

### Redis: five jobs, one instance, five prefixes

Redis is doing dedup indexing, entity alias caching, inference result
caching, rate limiting, and the review queue. These have different
eviction requirements (the dedup index must never be evicted; the
inference cache is fine as LRU) and different data structures (Streams for
the review queue, not a list, because reviewer claims and
acknowledgement need consumer groups). Running one undifferentiated Redis
with `allkeys-lru` would let cache pressure evict the dedup index, which
is a correctness bug, not a performance one. Local dev runs a single Redis
container; the prefix and per-job policy discipline (`dd:*`, `ent:*`,
`inf:*`, `rl:*`/`fetch:*`, `rq:*`) is enforced in application code, since
`maxmemory-policy` is set per Redis instance, not per key prefix.

### Neo4j: only if the queries earn it

Neo4j holds the corporate entity graph: companies, people, filings, and
the relationships between them, with temporal validity windows so the
graph can answer "what did this look like when the news broke," not just
"what does it look like now."

The justification for running a graph database at all lives in
`docs/GRAPH_MODEL.md` section 6.3: impact propagation, interlocking
director detection, sector contagion, entity disambiguation by graph
proximity, and promoter pledge cascade detection. These are traversal and
path-finding queries that are painful to express and slow to run in SQL.
If those queries end up not being where the value is, or if they turn out
to be servable from Postgres with a recursive CTE at acceptable latency,
that is a real finding to report, not something to paper over. Nothing in
this system requires Neo4j to exist for its own sake.

### Postgres: audit, review, and the golden set

Postgres owns the things that are genuinely relational and where
durability of a human decision matters: the event audit log (mirrored from
`news.events.v1`), reviewer decisions from the review queue, and the
golden set used for evaluation. Unlike Neo4j, the review decisions and
golden set labels are not derivable from Kafka; they are inputs, not
projections, and are the one part of Postgres that Phase 1's "everything
derived is rebuildable" rule does not apply to.

### Object storage (MinIO locally, S3 in a real deployment)

Raw immutable documents and Parquet archives. Not queried directly by any
online path; it exists so `news.raw.v1`'s payloads have somewhere durable
to live if the topic itself is trimmed, and so a backfill has a source
that isn't "re-fetch it from BSE again."

## Kafka topic reference

| Topic | Key | Partitions | Retention | Cleanup |
|---|---|---|---|---|
| `news.raw.v1` | `source_id` | 12 | 30d | delete |
| `news.deduped.v1` | `cluster_id` | 12 | 30d | delete |
| `news.resolved.v1` | `primary_isin` | 24 | 7d | delete |
| `news.events.v1` | `primary_isin` | 24 | infinite | compact |
| `news.impacts.v1` | `affected_isin` | 24 | 90d | delete |
| `security.master.v1` | `isin` | 6 | infinite | compact |
| `*.dlq` | original key | 3 | 90d | delete |

Schemas are Avro, registered against Schema Registry (`schemas/avro/`), not
JSON. Evolution is backward compatible only: new fields are optional with a
default. A breaking change is a new topic version (`.v2`) with a documented
dual-write migration, never an in-place break to an existing topic.

`docker-compose.yml` runs Kafka as a single KRaft broker for local
development. The production replication settings this system is designed
around (`min.insync.replicas=2`, replication factor 3, producers blocking
rather than losing data on broker loss) are documented here so they aren't
lost, but a one-node local broker cannot actually provide them. Don't treat
the Compose file as a durability reference.

### Partitioning `news.resolved.v1` (section 4.3 of the spec)

Keying by `primary_isin` gives per-entity ordering, which matters: two
events about the same company have to land in publication order or a
downstream graph write can apply a stale state on top of a newer one. The
cost is a hot partition on a day with disproportionate news volume for one
company (a results day for a large-cap name, for instance).

This has not been measured against real traffic yet, since the streaming
spine (Phase 4) hasn't been built. Once connectors are live, the plan is to
measure actual partition skew before choosing between: accepting it (news
volume may simply be low enough that one hot partition still fits inside a
single consumer's throughput), a composite key
(`isin:bucket(content_hash, n)`, which trades strict per-entity ordering
for balance), or over-partitioning and letting the consumer group
rebalance. This section will be updated with the measured skew and the
decision once that data exists.

### Delivery semantics

The target is effectively-once via idempotent processing, not
exactly-once transactions across systems, because Kafka's exactly-once
guarantees are Kafka-to-Kafka only and don't extend to Neo4j or Postgres.

- Producers: `enable.idempotence=true`, `acks=all`.
- Consumers: manual offset commit after the downstream write succeeds.
  At-least-once delivery, made harmless by idempotent writes.
- Every message carries `content_hash`. Neo4j `MERGE`s on it (never
  `CREATE`s), Postgres upserts with `ON CONFLICT (content_hash) DO
  NOTHING`, Redis uses `SETNX`.

## Three timestamps, always

Every record and every Kafka message carries `event_ts` (when the
underlying thing happened), `published_ts` (when the source published it),
and `ingested_ts` (when a connector fetched it). All aggregation and all
graph temporal-validity filtering use `published_ts`. Using `ingested_ts`
for either is the most common way a system like this leaks future
information into what should be a historical view; every schema in
`schemas/avro/` carries all three fields for this reason, even on topics
where `event_ts` is usually null until extraction happens.

## Orchestration plane: what's actually built

Unlike the rest of Phase 1, the orchestration plane's five Kubeflow
Pipelines are further along than the build order's ordering would suggest,
because they don't depend on the streaming spine to exist first. P1
(backfill), P4 (graph maintenance), and P5 (graph rebuild) are fully real:
they run against the live Docker Compose Kafka, Neo4j, and Postgres, not
mocked. P2 (evaluation) and P3 (feedback) have real plumbing but an
honestly-labeled placeholder standing in for the model cascade, which
doesn't exist yet -- see `pipelines/README.md` for exactly what's verified
and what's a documented gap.

They're implemented with the KFP v2 SDK and run via `kfp.local`
(`local.init(runner=local.SubprocessRunner())`), which executes real
`@dsl.component`/`@dsl.pipeline` code with no Kubernetes cluster --
satisfying this project's own constraint that everything be testable
locally. Katib didn't get the same treatment: it's a Kubernetes CRD-based
operator with no local-execution equivalent, so `katib/experiment.yaml` is
a real, valid manifest but genuinely needs a cluster to run; `katib/objective.py`,
the trial objective function itself, is real and independently testable
without one. See `katib/README.md`.

## What's not built yet

The model cascade and KServe deployment, a real Neo4j writer/Postgres sink
consuming `news.resolved.v1` into `news.events.v1` (there's nothing to
write until a model scores something), impact propagation, the promotion
gate, the review UI, and a running Katib search (the objective function is
real; the search itself needs a cluster). Each has its own phase in the
build order and its own verification step before the next phase starts.

Connectors and the dedup/entity resolution Kafka consumers, previously
listed here as not built, are real now -- see "Real as of now" above and
`docs/RUNBOOK.md`. NSE stays unbuilt on purpose (no legitimate public API
exists; see `docs/DATA_SOURCES.md`), and the IR RSS connector is generic
but idle until a specific company's feed URL is chosen.
