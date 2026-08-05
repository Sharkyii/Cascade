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

## Deploy

Not yet defined beyond local Docker Compose. KServe and Kubeflow enter the
picture starting in Phase 6; this section gets a real deployment procedure
once that phase exists.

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

Not yet built. The full procedure: wipe Neo4j, replay `news.events.v1`
from offset zero, and confirm the resulting graph matches the pre-wipe
state (or, for a genuine disaster-recovery run, is simply correct).
Documented here once Phase 5 delivers it, since this is also the
mechanism the spec requires as proof that Neo4j is truly derived state.

## When the promotion gate fires

Not yet built (Phase 8). Once it exists: what a gate failure looks like in
practice, where to find the regression details in
`cascade.evaluation_run`, and the decision tree for whether to fix the
prompt/config and re-run P2, or to accept the regression as expected and
override the gate manually (and who is allowed to make that call).
