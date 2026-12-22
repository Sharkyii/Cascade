# Cascade

Cascade is a streaming pipeline for Indian financial news and regulatory filings. It
pulls announcements from BSE and SEBI, drops duplicates, works out which listed
company each one is about, and serves the result through a small HTTP API, one
company's news at a time.

It extracts facts and attaches a confidence score; it does not give trading advice.

## Why this exists

Indian market news is spread across exchange announcements, SEBI filings and company
investor-relations feeds. The same story shows up several times, and half the work is
just figuring out which company a notice is actually about ("RIL", "Reliance
Industries Ltd." and "Reliance" are the same ISIN). Cascade does that part properly:
near-duplicate detection, entity resolution against a company graph, and a delivery
path that doesn't lose or double-count messages when something goes down.

## Architecture (what's built)

Everything in this diagram runs and can be demoed locally; see
[docs/RUNBOOK.md](docs/RUNBOOK.md).

```mermaid
flowchart TD
    classDef source fill:#eef2ff,stroke:#6366f1,color:#1e1b4b
    classDef topic fill:#fff7ed,stroke:#f97316,color:#7c2d12
    classDef worker fill:#ecfdf5,stroke:#10b981,color:#064e3b
    classDef store fill:#fef2f2,stroke:#ef4444,color:#7f1d1d
    classDef dlq fill:#f3f4f6,stroke:#6b7280,color:#111827

    SRC["BSE / SEBI RSS"]:::source --> Conn["Connectors"]:::worker --> T1[["news.raw.v1"]]:::topic
    T1 --> Dedup["Dedup consumer<br/>SimHash LSH"]:::worker --> T2[["news.deduped.v1"]]:::topic
    T2 --> ER["Entity resolution consumer<br/>cache → graph → fuzzy"]:::worker --> T3[["news.resolved.v1"]]:::topic
    T3 --> Sink["Postgres sink<br/>ON CONFLICT DO NOTHING"]:::worker --> PG[("Postgres<br/>resolved_news")]:::store
    PG --> API["Query API (FastAPI)<br/>/companies/{isin}/news · /news · /health"]:::worker

    Dedup -.-> Redis[("Redis<br/>dd:* seen-set, ent:* alias cache")]:::store
    ER -.-> Redis
    ER -.-> Neo4j[("Neo4j<br/>company graph")]:::store

    Dedup -. bad message .-> D1[["*.dlq topics"]]:::dlq
    ER -. bad message .-> D1
    Sink -. bad message .-> D1
```

Orange boxes are Kafka topics (Avro, via Schema Registry), green boxes are the
services, red cylinders are the stores, and the dotted lines are the lookups each
stage makes. A separate, unrelated Cloudflare Workers deployment of an early slice
also exists; see [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md).

## How it handles failure

- **At-least-once delivery.** A consumer commits a message's offset only after Kafka
  confirms its output was written. If anything fails before that, the consumer rewinds
  and processes the same message again. A message can be processed twice, never zero
  times. ([kafka_io.py](services/streaming/kafka_io.py))
- **Duplicates are harmless.** Every write is idempotent on `content_hash`: Postgres
  uses `INSERT ... ON CONFLICT (content_hash) DO NOTHING`, and Redis dedup uses
  `SET NX` and stores its keep/drop decision, so a redelivered message gets the same
  answer.
- **Bad messages go to a DLQ, outages don't.** A message that can't be decoded or is
  missing fields goes straight to `<topic>.dlq` with the original bytes and the error
  in headers. Other errors are retried at 1s/4s/16s first. If Kafka, Postgres or
  Neo4j is *down*, nothing is DLQ'd: the consumer waits and consumer lag grows.
  ([dlq.py](services/streaming/dlq.py))
- **Neo4j down degrades, doesn't crash.** Entity resolution marks messages
  `unresolved` and keeps going.

Drilled against the real stack: Kafka stopped for 30s mid-run (300/300 messages
arrived, no duplicates), Neo4j stopped, Postgres stopped, a non-Avro message, and a
full topic replay (0 rows added). Details in
[docs/FAILURE_MODES.md](docs/FAILURE_MODES.md).

## Query API

```bash
curl localhost:8000/health
curl "localhost:8000/companies/INE002A01018/news?limit=20"
curl "localhost:8000/news?limit=20&cursor=<next_cursor>"
```

Responses are `{"items": [...], "next_cursor": "..."}`. Pagination uses a cursor
(the `published_ts` and `content_hash` of the last item), not `OFFSET`, backed by an
index on `(primary_isin, published_ts DESC, content_hash)`:

1. `primary_isin` first, because it's the equality filter: one company's rows sit
   together.
2. `published_ts DESC` next, so within a company the rows are already in the order the
   API returns them: Postgres reads the first 20 and stops, with no sort.
3. `content_hash` last, to break ties between articles with the same timestamp, so the
   cursor identifies exactly one row and nothing is skipped or repeated between pages.

## Measured numbers

Machine: AMD Ryzen 9 270 (8 cores / 16 threads), 14 GiB RAM, Linux, everything in
Docker Compose on the same box. Measured 2026-12-22.

| What | Result |
|---|---|
| Dedup consumer | 193 msg/s (1,000 messages, one process) |
| Entity resolution consumer | 117 msg/s (three Neo4j round trips per message: the bottleneck) |
| Postgres sink | 495 msg/s |
| Company news query, 200k rows | 0.27 ms in Postgres, index-only scan, no sort step (`EXPLAIN ANALYZE`) |
| API, first page vs page 500 of `/news` (200k rows) | p50 4.7 ms vs 5.5 ms, p99 8.7 ms vs 9.7 ms (1,000 sequential requests each) |

Each consumer handles one message at a time and commits synchronously, which costs
throughput in exchange for the simple delivery guarantee above. The API latencies were
measured while the machine was under heavy unrelated load, so treat them as an upper
bound. Pages deep into the feed cost the same as the first page, which is the point of
cursor pagination.

## Getting started

Needs Docker and Python 3.12.

```bash
docker compose up -d kafka schema-registry redis neo4j postgres
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r services/requirements.txt
docker compose run --rm kafka-topics-init
docker exec -i cascade-neo4j cypher-shell -u neo4j -p cascade_local_dev < neo4j/init/001_constraints.cypher
(cd services/security_master_loader && python load.py --csv seed_data/security_master_sample.csv)

python scripts/send_sample_news.py --count 10 --duplicate --bad
python -m services.streaming.dedup_consumer --max-messages 1000
python -m services.streaming.entity_resolution_consumer --max-messages 1000
python -m services.streaming.postgres_sink --max-messages 1000
make api
```

Unit tests need nothing running: `cd services && pytest`.

## Repository layout

```
connectors/              BSE and SEBI RSS connectors (real feeds), plus a separate
                         Reddit lane (connectors/social/) that never feeds the pipeline.
services/dedup/          SimHash near-duplicate detection (pure functions, unit tested).
services/entity_resolution/  Name -> ISIN resolution chain (pure, unit tested).
services/streaming/      Kafka consumers, the Postgres sink, DLQ handling, and the
                         Redis / Neo4j wiring.
services/api/            The FastAPI query API.
services/security_master_loader/  Loads the company list into Neo4j.
schemas/avro/            Avro schema for every topic.
postgres/init/           Postgres tables and indexes.
neo4j/init/              Neo4j constraints and the fulltext index.
kafka/scripts/           Topic creation, including the .dlq topics.
scripts/                 send_sample_news.py: synthetic test messages.
cloudflare/              Separate live deployment of an early slice on Cloudflare Workers.
docs/                    Architecture, runbook, failure modes, data sources.
```

## Planned (not built)

- A sentiment / extraction model step that turns resolved news into events on
  `news.events.v1`, which becomes the long-term source of truth.
- A Neo4j writer and impact propagation: when a supplier files bad news, surface the
  customers exposed to it (`news.impacts.v1`).
- A review queue for low-confidence results, and a golden set to evaluate against.
- Merging near-duplicates into one cluster (today a near-duplicate is simply dropped).
- Spreading unresolved messages across partitions (they currently all share the
  `UNRESOLVED` key).
- Later: OpenTelemetry tracing, an API cache, and load tests.

## Constraints

- No model is trained from scratch; any model added later is pretrained and open source.
- No output is phrased as investment advice.
- Only the sources in [docs/DATA_SOURCES.md](docs/DATA_SOURCES.md) are ingested.
- Everything runs locally on Docker Compose; no Kubernetes needed.

## License

MIT. See [LICENSE](LICENSE).
