# Deployment

Cascade has two implementations now, not one.

**The reference design** -- Kafka, Redis, Neo4j, Postgres, KServe, Kubeflow,
runnable locally via `docker-compose.yml` -- is what the rest of this repo's
documentation describes, and stays the target architecture for a real
production deployment on a Kubernetes cluster with GPU nodes.

**The Cloudflare deployment** (`cloudflare/`) is a real, live, working
implementation of a first slice of that same system, built because the
alternative -- self-hosting the reference stack on a VM -- needs a credit
card on file with any provider that offers real persistent compute (checked:
Oracle, AWS, GCP, Azure, Hetzner, DigitalOcean, Render, Railway, Fly.io, all
of them), and because a paid Cloudflare account plus three free-tier managed
services get most of the way there without one.

This document explains the substitution, what's gained and lost by making
it, and how to run the result. It is not a hosting detail bolted onto the
existing design -- it's a real architecture fork, and it's documented as one
so nobody mistakes the deployed system for "the spec, just hosted
differently."

## The substitution

| Spec component | Cloudflare-native replacement | What changes |
|---|---|---|
| Kafka (`news.raw/deduped/resolved.v1`) | Cloudflare Queues | 24h retention instead of 7-30 days on the free tier; no partition-key ordering (this slice processes sequentially in the consumer instead) |
| Kafka (`news.events.v1`) | A Postgres table on Neon | Becomes the actual source of truth directly, not a topic Postgres derives from. Rebuild-by-replay becomes rebuild-by-query. This isn't a new concept for this project -- `cascade.event_audit_log` in `postgres/init/001_schema.sql` already mirrored this shape; the table just becomes authoritative instead of derived. |
| Redis | Upstash Redis (REST API) | Same key design (`dd:*`, `ent:*`), same TTL intent, HTTP instead of the raw Redis protocol (Workers can't do raw TCP to Redis; Upstash's REST client is built for exactly this) |
| Neo4j | Neo4j Aura Free | Reads at request time go through Aura's HTTP Query API, since Workers can't speak raw Bolt/TCP either. Offline admin/seed work (loading the security master) still uses the standard Bolt driver, because that script runs on a normal machine, not inside the Workers runtime. |
| Postgres | Neon Postgres | Same role, accessed via Cloudflare Hyperdrive (connection pooling + edge setup) instead of a direct connection |
| Object store (MinIO/S3) | Cloudflare R2 | Not wired up yet -- R2 needs a one-time "Enable R2" click in the dashboard that hasn't happened. Raw document archival is a gap in the current deployment, not a design decision. |
| KServe (S1 FinBERT) | Workers AI, `@cf/huggingface/distilbert-sst-2-int8` | A real fidelity loss, not just a hosting change: this is SST-2 binary sentiment (positive/negative, trained on movie reviews), not FinBERT's 3-way finance-tuned classification. Flagged, not hidden. |
| KServe (S2/S3 LLM) | Workers AI Qwen instruct models | Not built yet in this deployment |
| Kubeflow / Katib | Not replaced | Out of scope for the Cloudflare deployment entirely. No batch/scheduled orchestration plane exists here; the one Cron Trigger in `cloudflare/wrangler.jsonc` covers the one connector that exists so far. |

## Why Kafka became a Postgres table instead of a Kafka-compatible service

This needed a real decision, not just a default. Upstash used to offer a
Kafka-compatible service; it was deprecated in September 2024 and shut down
in March 2025, so it isn't an option. The remaining Kafka-protocol-compatible
options with a card-free tier (WarpStream: $400 non-expiring credit; Redpanda
Serverless: $100 credit, 30-day trial) both eventually need a card once the
credit runs out, and both would require getting a Kafka wire-protocol client
working inside the Workers V8 runtime -- real added complexity for a first
deployment.

Given `news.events.v1`'s actual job is "infinite, compacted, replayable
source of truth, one row per `content_hash`" -- that's already what a
Postgres table with `ON CONFLICT (content_hash) DO NOTHING` gives you
directly. Cascade's own Postgres schema already modeled the event log this
way as a derived audit copy; this deployment just makes that table
authoritative instead. Neo4j (once graph writes exist in this deployment)
gets rebuilt by querying that table instead of replaying a topic from offset
zero -- same rebuildability guarantee the spec calls for, different
mechanism to get there.

The real cost of this choice: no independent consumer groups replaying from
arbitrary offsets, and no true Kafka partition-key ordering. For a
single-deployment hobby-scale system, a table serves the "rebuildable source
of truth" role fine. If this ever needs multiple independent consumers
reading the event log at their own pace, that's the point to revisit whether
a real Kafka-compatible service is worth the card.

## Running it

See [cloudflare/README.md](../cloudflare/README.md) for account setup and
deploy steps. Short version: three free signups (Neon, Upstash, Neo4j Aura),
hand over the credentials, and the rest is `wrangler` commands against the
already-paid Cloudflare account.

## What's built vs. what's next

**Built:** one IR RSS connector on a Cron Trigger, feeding a queue consumer
that does SimHash dedup, entity resolution (cache -> Aura fulltext -> fuzzy
match), sentiment classification, and an idempotent upsert into Neon.

**Not built:** S2/S3 LLM verification and structured extraction, impact
propagation, the review queue, R2 archival (blocked on a manual dashboard
step), the promotion gate, additional connectors, and any orchestration
plane equivalent to Kubeflow. These follow the same phase-by-phase,
verify-before-proceeding discipline as the rest of this repo's build order --
they're just not started yet.
