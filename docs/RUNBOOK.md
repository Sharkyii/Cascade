# Runbook

Operational procedures for Cascade. This is a living document; sections
covering components that don't exist yet (KServe deployment, the promotion
gate, chaos test results) are placeholders until those phases land, but the
local-dev procedures below work today against `docker-compose.yml`.

## Local environment

**Start everything:**

```bash
docker compose up -d
docker compose ps
```

Wait for all services to report healthy before running anything against
them; several containers (Kafka, Neo4j, Postgres) have startup healthchecks
in the Compose file specifically so dependent steps don't race a
not-yet-ready broker or database.

**Create Kafka topics** (idempotent; safe to re-run):

```bash
docker compose run --rm kafka-topics-init
```

**Apply Neo4j constraints:**

```bash
docker exec -i cascade-neo4j cypher-shell -u neo4j -p cascade_local_dev \
  < neo4j/init/001_constraints.cypher
```

Postgres schema applies automatically on first container start via
`postgres/init/001_schema.sql` (standard `docker-entrypoint-initdb.d`
behavior). If the schema changes after the volume already exists, either
apply the new SQL by hand against the running container or drop the
`postgres_data` volume and let it re-initialize.

**Load the security master:**

```bash
cd services/security_master_loader
pip install -r ../requirements.txt
python load.py --csv seed_data/security_master_sample.csv
```

**Run unit tests:**

```bash
cd services
pip install -r requirements.txt
pytest -v
```

**Tear down:**

```bash
docker compose down       # keep volumes
docker compose down -v    # also drop volumes: full reset
```

## Streaming spine: connectors and consumers

Real, verified against live data. Run from the repo root, with
`docker compose up -d` already running and `pip install -r
services/requirements.txt` done.

**Fetch real data in:**

```bash
python -m connectors.bse     # BSE notices, official RSS
python -m connectors.sebi    # SEBI disclosures, official RSS
# python -m connectors.ir_rss --feed-url <real-url> --source-id-prefix <SYMBOL>  # once you have one
```

**Process it through dedup and entity resolution:**

```bash
python -m services.streaming.dedup_consumer --max-messages 200
python -m services.streaming.entity_resolution_consumer --max-messages 200
```

Drop `--max-messages` to run as a long-lived consumer instead of a bounded
batch. Both commit offsets manually after their downstream write succeeds
(spec section 4.4), so re-running is safe -- already-processed messages
won't be reprocessed.

**Check what happened:**

```bash
# partition offsets, to confirm messages actually landed
docker exec cascade-kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic news.resolved.v1

# real dd:*/ent:* keys in Redis
docker exec cascade-redis redis-cli --scan --pattern "dd:*"
docker exec cascade-redis redis-cli --scan --pattern "ent:*"
```

Entity resolution against real BSE/SEBI notices will mostly come back
`unresolved` -- these are administrative/enforcement notices, not
necessarily about the 10 companies currently in the security master. Not
a bug; the small fraction that do resolve (confirmed with real Reliance,
Infosys, and TCS mentions while building this) prove the Redis cache and
Neo4j fulltext lookup are both genuinely wired up.

**Social lane (Reddit)** is separate and not runnable without your own
approved Reddit API app (`connectors/social/reddit.py`; see
`docs/DATA_SOURCES.md`). Once you have `REDDIT_CLIENT_ID`/`REDDIT_CLIENT_SECRET`:

```bash
export REDDIT_CLIENT_ID=...
export REDDIT_CLIENT_SECRET=...
python -m connectors.social.reddit
```

This produces to `social.raw.v1` only -- nothing here feeds the consumers
above.

## Kubeflow Pipelines

All five pipelines from spec section 9 are implemented and run locally via
`kfp.local` -- no Kubernetes cluster needed. Full detail on what's real
versus a documented placeholder in each is in `pipelines/README.md`.

```bash
pip install -r pipelines/requirements.txt
python pipelines/run_local.py p1_backfill             # manual: sample records into news.raw.v1
python pipelines/run_local.py p4_graph_maintenance    # weekly: security master refresh, integrity checks
python pipelines/run_local.py p5_graph_rebuild         # manual/DR: see "Graph rebuild (P5)" below
python pipelines/run_local.py p2_evaluation             # nightly/config-change: golden set -> metrics
python pipelines/run_local.py p3_feedback                # daily: review decisions -> golden set -> triggers P2
```

Add `--compile-only` to just produce `pipelines/compiled/<name>.yaml`
without running anything.

## Deploy

Not yet defined beyond local Docker Compose. KServe enters the picture
starting in Phase 6; this section gets a real deployment procedure once
that phase exists. Kubeflow Pipelines itself doesn't need a cluster for
local dev -- see "Kubeflow Pipelines" above -- but actually submitting
these to a real Kubeflow installation (rather than running them via
`kfp.local`) is also undefined here yet.

## Rollback

Not yet defined. Once the promotion gate (Phase 8) exists, this section
covers canary rollback: what triggers an automatic rollback on the 10%
traffic split, and how to force a manual rollback to a prior prompt/model
version.

## DLQ replay

Not yet built. Per the spec, every stage's DLQ needs a replay tool taking
the original message, its error class, and the consumer offset it failed
at, and re-injecting it into the pipeline after the underlying issue is
fixed. This section gets the actual command once that tool exists
(Phase 4/5, alongside the streaming spine and graph write path).

## Graph rebuild (P5)

Built and verified -- see `pipelines/README.md`. In the local reference
design, `cascade.event_audit_log` in Postgres plays `news.events.v1`'s
role as the replayable source of truth (see `docs/DEPLOYMENT.md` for why,
in the Cloudflare deployment, that's literal rather than just an analogy).

```bash
docker compose up -d
pip install -r pipelines/requirements.txt
python pipelines/run_local.py p5_graph_rebuild
```

This wipes `:Event` and `:Article` nodes (never `:Company`/`:Person`/`:Sector`
-- those are security-master reference data, not derived from the event
log) and replays every row currently in `cascade.event_audit_log`. Confirm
it worked:

```cypher
MATCH (e:Event)-[:ABOUT]->(c:Company) RETURN e.event_id, e.type, c.symbol;
```

For a genuine disaster-recovery drill rather than a routine check, compare
the resulting graph against a known-good snapshot taken before the wipe,
not just "did it run without erroring."

## When the promotion gate fires

Not yet built (Phase 8). Once it exists: what a gate failure looks like in
practice, where to find the regression details in
`cascade.evaluation_run`, and the decision tree for whether to fix the
prompt/config and re-run P2, or to accept the regression as expected and
override the gate manually (and who is allowed to make that call).
