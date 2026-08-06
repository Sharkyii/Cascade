# Agent instructions for Cascade

This file is for any AI coding agent working in this repository, regardless of which
tool is driving it. If you are Claude Code specifically, also read [CLAUDE.md](CLAUDE.md)
for tool-specific notes; the two are meant to be read together, not as duplicates.

Read the full project spec before writing code if you have not already. If you were
handed this repo without the spec, ask for it rather than guessing at requirements from
the code alone. Several decisions in here (why Neo4j exists, why the graph and Postgres
sinks are both "derived" rather than authoritative, why Redis is split into five
prefixes) will look arbitrary without it.

## What this project is

A streaming platform that ingests Indian financial news and filings, runs them through
a small cascade of pretrained models, resolves the entities mentioned against a
corporate knowledge graph, and propagates the impact of an event to other companies in
the graph. It is not a model training project and it does not produce trading
recommendations.

## Ground rules that apply to every change

- Do not train a model from scratch. Every model in the cascade is pretrained and
  open source. If a task seems to require training, stop and flag it rather than
  quietly writing training code.
- Do not phrase any output as investment advice. The system emits facts and a
  confidence score. Wording that reads as a recommendation is a bug.
- Only ingest from the sources listed in `docs/DATA_SOURCES.md`. If a new source
  looks useful but its terms of service are ambiguous, do not scrape it. Log the
  decision to skip it in that file and move on.
- `news.events.v1` is the source of truth. Neo4j and Postgres are derived views and
  must stay rebuildable by replaying that topic. If you write code that makes either
  store hold information that cannot be reconstructed from the event log, stop and
  raise it before merging.
- Every write to Neo4j, Postgres, or Redis in the hot path must be idempotent on
  `content_hash`. Neo4j uses `MERGE` on the unique key, never `MERGE` on a full
  property map (that creates duplicate nodes the moment any property differs).
  Postgres uses `ON CONFLICT (content_hash) DO NOTHING`. Redis uses `SETNX`.
- Every record and every Kafka message carries three timestamps: `event_ts`,
  `published_ts`, and `ingested_ts`. Aggregation and graph validity filtering always
  use `published_ts`. Using `ingested_ts` for either is the most common way this
  system leaks future information into a backtest; treat it as a real bug, not a
  style nit.
- A component that skips schema validation, or emits JSON on a topic that should be
  Avro, is not done. Schema Registry compatibility checks are part of the definition
  of done for anything touching Kafka.

## Working style

- Prefer small, verifiable changes over large speculative ones. The build order in
  the spec (`docs/ARCHITECTURE.md` has a summary, the original spec has the full
  version) exists because each phase should be checkable before the next one starts.
  Don't jump ahead to KServe deployment while the dedup processor is still unproven.
- When you hit a design decision the spec leaves open (partition key strategy, cache
  TTLs, cap depth on graph traversal), make a choice, document why in the relevant
  doc under `docs/`, and move on. Don't leave a `TODO: decide this later` in code
  that a later engineer has to chase down.
- If a measurement is required (dedup ratio, cache hit rate, partition skew,
  latency), report the actual number once you have one. "It works" is not a
  deliverable in this project; a number is.
- If something in the spec turns out to be wrong once you have real numbers (FinBERT
  underperforming on Indian financial text, the graph queries in section 6.3 not
  actually justifying Neo4j), say so plainly instead of quietly working around it.
  Recommending we drop a component is a valid outcome here.
- Never inline a prompt string in application code. Prompts live in `prompts/` as
  versioned files with an ID and a semver, referenced by version from serving config.

## Code layout conventions

- `services/<name>/` holds one processing stage as close to a pure function as
  possible, with its I/O (Kafka, Redis, Neo4j, Postgres clients) kept at the edges
  and unit tested separately from the core logic. Dedup and entity resolution in
  particular should be testable without any of the infrastructure running.
- `schemas/avro/<topic>.avsc` is the schema for a topic. A schema change is
  backward compatible by default (new fields optional with a default) or it is a
  new topic version (`.v2`) with a documented migration, never an in-place break.
- `neo4j/init/` and `postgres/init/` hold DDL that runs before any data loads.
  Constraints and indexes go in before the first write, not after.
- `docs/` is not optional scaffolding. `docs/ARCHITECTURE.md` should always explain
  why each store was chosen, in terms of what it does that the others can't, not
  just what data it holds.

## Testing expectations

- Dedup and entity resolution ship with unit tests that do not require Docker
  Compose to be running.
- Any consumer that maintains state (graph writer, Postgres sink, aggregation) needs
  a test that replays the same message twice and asserts no duplicate write and no
  changed state on the second pass.
- Before claiming a phase from the build order is complete, the corresponding
  verification step for that phase should actually have been run, not assumed.

## The streaming spine (`connectors/`, `services/streaming/`)

Real, not scaffolded: BSE and SEBI connectors, the dedup and entity
resolution Kafka consumers, and their Redis/Neo4j wiring all run against
live data -- see `docs/RUNBOOK.md` for exact commands and what a real run
looks like. The dedup and resolution *decision logic* stays exactly what's
in `services/dedup/simhash.py` and `services/entity_resolution/resolver.py`
(pure, unit tested); `services/streaming/*.py` is I/O only. Don't move
decision logic into the streaming layer or vice versa -- that separation
is what let the pure functions get unit tested without any infra running
in the first place.

**The social lane (`connectors/social/`) must never feed the fact
pipeline.** It produces to `social.raw.v1`, a different topic with a
different schema (`schemas/avro/social_raw_v1.avsc`, no `primary_isin`, no
confidence field). Neither `dedup_consumer.py` nor
`entity_resolution_consumer.py` reads from it, and nothing should ever
change that without revisiting `docs/DATA_SOURCES.md`'s reasoning first --
this boundary exists specifically because social content's provenance
can't be verified the way a filing's can, and merging the lanes would
quietly turn Reddit chatter into a "confidence-scored fact."

Avro's `long` is signed 64-bit; SimHash fingerprints are unsigned 64-bit.
Use `to_signed_64`/`from_signed_64` in `services/dedup/simhash.py` at any
serialization boundary, or you'll hit `OverflowError: Python int too
large to convert to C long` on roughly half of all real fingerprints (the
half with the top bit set) -- found this the hard way.

## Kubeflow Pipelines (`pipelines/`) and Katib (`katib/`)

These target `kfp.local` (`local.init(runner=local.SubprocessRunner())`),
which runs real `@dsl.component`/`@dsl.pipeline` code with no Kubernetes
cluster. Read `pipelines/README.md` before changing anything here --
it lists exactly what's verified against the live Docker Compose stack
versus what's an honestly-labeled placeholder (P2/P3's prediction step,
pending the model cascade that doesn't exist yet).

One real gotcha: **do not add `from __future__ import annotations` to any
file that defines a `@dsl.component`**. It breaks kfp's type introspection
in this SDK version (stringified annotations get misread as artifact
types) -- confirmed the hard way while building these; see the commit
history if you need the exact traceback. `pipelines/common/*.py` (no KFP
decorators) is fine either way.

Katib is different from KFP: it's a Kubernetes CRD-based operator with no
local-execution equivalent. `katib/experiment.yaml` is a real, valid
manifest but needs an actual cluster to do anything; `katib/objective.py`
is real and independently testable without one. Don't present the
Experiment as something you can "run" locally -- it can't be, and saying
otherwise is exactly the kind of overclaim this file tells you not to make.

## The Cloudflare deployment (`cloudflare/`)

This repo has a second, real implementation alongside the Docker Compose
reference stack: a live deployment on Cloudflare Workers plus Neon,
Upstash, and Neo4j Aura, built because self-hosting the reference stack
needs a credit card everywhere and this combination doesn't. Read
`docs/DEPLOYMENT.md` before touching anything in `cloudflare/` -- it has
the full substitution table and reasoning, not just a summary.

Constraints specific to that directory, because they trip up anyone
assuming Workers behave like a normal Node.js server:

- No raw TCP from Workers to Neo4j. Reads go through Aura's HTTP Query
  API (`cloudflare/src/lib/neo4j-http.ts`); only offline/admin scripts
  running outside the Workers runtime (like the security master loader)
  use the real Bolt driver.
- Redis access is via Upstash's REST client only, never a raw Redis
  protocol connection.
- Postgres access goes through the Hyperdrive binding, not a direct
  connection string.
- `cloudflare/` targets the free-tier substitution architecture in
  `docs/DEPLOYMENT.md`, not the spec's literal Kafka design. Don't "fix"
  it to look more like Kafka without re-reading why the substitution was
  made in the first place.

## What not to do

- Don't stand up Training Operator or Notebooks in the Kubeflow deployment. They are
  explicitly out of scope.
- Don't implement live, per-message inference as a Kubeflow Pipeline. KFP is for
  scheduled and triggered batch work (backfills, evaluation, graph maintenance).
  Live inference goes through the streaming plane and KServe.
- Don't buffer backpressure in application memory. Consumer lag is the queue. If a
  worker is falling behind the GPU, let lag grow and be visible; don't paper over it
  with an in-process buffer.
- Don't add a fallback, a retry, or a cache for a failure mode the spec doesn't call
  for. The failure modes that matter are listed in `docs/FAILURE_MODES.md`; build for
  those, not for hypothetical ones.
