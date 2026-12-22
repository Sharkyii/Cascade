# Runbook

How to run Cascade locally, check that it's working, and handle the
failures it's built for. Everything here works against `docker-compose.yml`.
All commands run from the repo root, with Python 3.12.

## Local environment

**Start the stack** (Kafka, Schema Registry, Redis, Neo4j, Postgres):

```bash
docker compose up -d kafka schema-registry redis neo4j postgres
docker compose ps        # wait until healthy
```

**One-time setup:**

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r services/requirements.txt

docker compose run --rm kafka-topics-init          # topics + .dlq topics (idempotent)
docker exec -i cascade-neo4j cypher-shell -u neo4j -p cascade_local_dev \
  < neo4j/init/001_constraints.cypher
(cd services/security_master_loader && python load.py --csv seed_data/security_master_sample.csv)
```

Postgres DDL in `postgres/init/` runs automatically on a fresh volume. On
a volume that already exists, apply new files by hand:

```bash
make postgres-init       # applies postgres/init/003_resolved_news.sql
```

**Unit tests** (no stack needed):

```bash
cd services && pytest -v
```

**Tear down:** `docker compose down` (keep data) or `docker compose down -v`
(drop volumes).

## Running the pipeline

```
connectors / sample script -> news.raw.v1 -> dedup -> news.deduped.v1
  -> entity resolution -> news.resolved.v1 -> postgres sink -> Postgres -> API
```

**Get data in**, either real feeds or synthetic test messages:

```bash
python -m connectors.bse
python -m connectors.sebi
python scripts/send_sample_news.py --count 10 --duplicate --bad   # synthetic, clearly labeled
```

**Run the consumers.** Without `--max-messages` each one runs until you
stop it; with it, it stops once the topic is drained.

```bash
python -m services.streaming.dedup_consumer --max-messages 1000
python -m services.streaming.entity_resolution_consumer --max-messages 1000
python -m services.streaming.postgres_sink --max-messages 1000
```

**Serve it:**

```bash
make api                                  # uvicorn services.api.app:app --port 8000
curl localhost:8000/health
curl "localhost:8000/companies/INE002A01018/news?limit=20"
curl "localhost:8000/news?limit=20&cursor=<next_cursor from the previous page>"
```

**Check what happened:**

```bash
docker exec cascade-kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic news.resolved.v1
docker exec cascade-postgres psql -U cascade -d cascade \
  -c "select primary_isin, resolution_method, count(*) from cascade.resolved_news group by 1, 2"
```

Real BSE/SEBI notices mostly come back `unresolved`. They're
administrative notices, often not about the 10 companies in the sample
security master. That's expected, not a bug.

## Delivery guarantee (why replays are safe)

At-least-once. Each consumer commits a message's offset only after Kafka
confirms its output was written (`services/streaming/kafka_io.py`). If
anything fails first, the offset isn't committed, the consumer rewinds,
and the message is processed again. So a message can be processed twice
but never zero times. Twice is harmless, because every write is
idempotent on `content_hash`:

- Redis dedup: `SET NX` on `dd:seen:{hash}`, and the stored decision means
  a redelivered message gets the same keep/drop answer.
- Postgres: `INSERT ... ON CONFLICT (content_hash) DO NOTHING`.

## DLQ: inspect and replay

A message goes to `<source topic>.dlq` if it can't be decoded or is
missing fields (immediately), or if processing keeps failing for another
reason (after retries at 1s/4s/16s). An outage of Kafka, Postgres or
Neo4j never sends anything to the DLQ. The DLQ message is the original
bytes, with the reason in its headers.

```bash
python -m services.streaming.dlq show news.raw.v1.dlq
# [1:0] from news.raw.v1 offset 3 (1 attempts): SerializationError: Unexpected magic byte 116. ...

python -m services.streaming.dlq replay news.raw.v1.dlq   # after fixing the cause
```

`replay` re-sends each message to its original topic and commits, so each
DLQ message is replayed once.

## Rebuilding Postgres from Kafka

`cascade.resolved_news` is derived from `news.resolved.v1`. To rebuild
it, replay the topic with a fresh consumer group:

```bash
python -m services.streaming.postgres_sink --max-messages 1000000 --group-id replay-$(date +%s)
# processed 11 message(s): 0 inserted, 11 already present, 0 sent to DLQ
```

On a table that already has the data, this inserts nothing (that run is
the check that replays don't duplicate). `news.resolved.v1` keeps only 7
days, so a rebuild from an empty table only recovers the last week.

## Failure drills (run 2026-12-22, local Compose stack)

All three consumers were running as long-lived processes while each
dependency was stopped.

| Drill | What happened |
|---|---|
| Stop Kafka for 30s while 300 messages are in flight | 196/300 rows were in Postgres when Kafka stopped. 3 produces timed out (`_MSG_TIMED_OUT`); each was rewound and retried, not committed. After restart: 300/300 rows, 300 distinct `content_hash`, no DLQ, no tracebacks. Catch-up took ~90s, mostly consumer-group recovery after the broker restart. |
| Stop Neo4j, send 20 messages | Entity resolution kept running; all 20 came out `unresolved` (none dropped). After restarting Neo4j, new messages resolved again with no consumer restart. |
| Stop Postgres, send 20 messages | `/health` returned 503. The sink logged "Postgres unavailable" and waited; nothing went to the DLQ. After restart, 20/20 rows and `/health` back to 200. |
| Send one non-Avro message | Landed in `news.raw.v1.dlq` with `SerializationError` and its original offset in headers; the consumer carried on. |
| Replay `news.resolved.v1` into Postgres | 0 inserted, 11 already present. |

## Social lane (Reddit)

Separate, and not runnable without your own approved Reddit API app
(`connectors/social/reddit.py`; see `docs/DATA_SOURCES.md`):

```bash
export REDDIT_CLIENT_ID=...
export REDDIT_CLIENT_SECRET=...
python -m connectors.social.reddit
```

This produces to `social.raw.v1` only. Nothing in the pipeline above reads it.
