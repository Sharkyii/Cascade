# Kubeflow Pipelines (local reference stack)

Five pipelines from spec section 9's orchestration plane, implemented as
real KFP v2 SDK code and run locally via `kfp.local` -- no Kubernetes
cluster needed, per the project's own non-negotiable constraint that
everything is testable locally. This lives in the local reference stack,
not `cloudflare/`: Kubeflow needs a Kubernetes-style runtime, which
Workers can't provide (see `docs/DEPLOYMENT.md`).

Every pipeline here has actually been run against the Docker Compose stack
while writing this, not just written and assumed to work. See "What's
verified" below for exactly what that proved.

## Setup

```bash
pip install -r pipelines/requirements.txt
docker compose up -d      # Kafka, Neo4j, Postgres need to be running
docker exec -i cascade-neo4j cypher-shell -u neo4j -p cascade_local_dev \
  < neo4j/init/001_constraints.cypher
```

Run from the repo root, so the default connection strings
(`localhost:9092`, `bolt://localhost:7687`, `postgresql://localhost:5432/...`)
match `docker-compose.yml`.

## Running a pipeline

```bash
python pipelines/run_local.py p4_graph_maintenance
python pipelines/run_local.py p1_backfill
python pipelines/run_local.py p5_graph_rebuild
python pipelines/run_local.py p2_evaluation
python pipelines/run_local.py p3_feedback

python pipelines/run_local.py p4_graph_maintenance --compile-only   # just compile to YAML
```

Each run also compiles the pipeline to `pipelines/compiled/<name>.yaml`
first -- that YAML is the concrete, checkable proof each pipeline is valid
KFP, not just Python functions with decorators on them. `pipelines/compiled/`
and `local_outputs/` are gitignored; they're regenerated every run.

## What each pipeline does

| Pipeline | Trigger (per spec) | What's real |
|---|---|---|
| P1 Backfill | manual | Produces sample historical records as genuine Avro-encoded messages into `news.raw.v1` through Schema Registry -- not a JSON shortcut. Sample data is clearly-labeled synthetic fixtures (`pipelines/sample_data/backfill_sample.jsonl`), not real filings. |
| P2 Evaluation | config change + nightly | Real plumbing: loads `golden_set/items.jsonl`, writes a real row to `cascade.evaluation_run`. The "predict" step is an honestly-labeled placeholder (always predicts "neutral") standing in for the model cascade, which doesn't exist yet anywhere in this project. Against the current empty golden set, this correctly reports 0 items evaluated rather than inventing a score. |
| P3 Feedback | daily | Reads `cascade.review_decision` for approved corrections and reports what it found. Does not fabricate golden set entries: `golden_set/schema.json` requires real title/body/source_url, and `cascade.event_audit_log` doesn't retain article text by design (see `docs/GRAPH_MODEL.md`). Triggers P2 by calling its pipeline function directly (`run_p3_then_trigger_p2` in `p3_feedback.py`). |
| P4 Graph maintenance | weekly | Fully real: re-runs the security master MERGE (reusing `services/security_master_loader/load.py`'s actual query and CSV parsing, imported at module load time, not duplicated), reports temporal relationships due for manual validity review, finds orphan `:Company` nodes, and checks constraint/property integrity. |
| P5 Graph rebuild | manual / DR | Fully real: wipes `:Event`/`:Article` nodes, replays every row in `cascade.event_audit_log` (which plays `news.events.v1`'s role in this local design), MERGEs them back into Neo4j on `content_hash`. |

## What's verified

Run against a live Docker Compose stack while this was built:

- **P4**: merged all 10 seeded companies, `find_orphan_companies` correctly
  returned none (all 10 have `IN_SECTOR` relationships), `check_integrity`
  reported 0 missing properties and 7 installed constraints.
- **P1**: produced 4 real Avro messages into `news.raw.v1`, confirmed via
  partition offsets and a registered `news.raw.v1-value` subject in Schema
  Registry.
- **P5**: with two fixture rows inserted into `cascade.event_audit_log`,
  wiped and replayed the graph, confirmed both landed as `:Event` nodes
  correctly linked to their `:Company` via `:ABOUT`.
- **P2**: against the real (currently empty) golden set, wrote a real
  `evaluation_run` row reporting 0 items, no fabricated score.
- **P3**: with a fixture `review_decision` row inserted, correctly found
  and reported it, correctly declined to fabricate a golden set entry, and
  correctly triggered P2 afterward (confirmed via `python -m pipelines.p3_feedback`).

A real bug was caught and fixed in the process: `postgres/init/001_schema.sql`'s
`impact_audit_log` table had a foreign key to `event_audit_log(event_id)`,
but `event_id` had no uniqueness constraint, which Postgres requires for a
FK target. This silently broke schema initialization (only `event_audit_log`
was ever created; every table after it in the file failed) until it was
actually run for the first time here. Fixed by adding `UNIQUE` to `event_id`.

## Known gaps

- `cascade.review_decision` has no "already exported to the golden set"
  flag or watermark, so a real daily P3 would currently re-process the
  same historical decisions every run. Needs one before this runs
  unattended.
- P3 can't actually populate new golden set entries yet -- needs the raw
  object store archive (R2/MinIO, not yet wired up in either deployment)
  to recover article title/body text.
- P2's prediction step is a placeholder by necessity, not a shortcut: it's
  honest about not being a real model, and will get replaced once the
  model cascade (KServe locally, or Workers AI in the Cloudflare
  deployment) actually exists.

## Katib

Not the same story as KFP. Katib is a Kubernetes CRD-based operator with
no local-execution equivalent to `kfp.local` -- see `katib/README.md` for
what's real there (the objective function) versus what needs an actual
cluster (the search itself).
