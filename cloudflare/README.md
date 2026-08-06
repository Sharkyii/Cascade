# Cascade on Cloudflare (free-tier deployment)

This is a separate, real implementation of a slice of Cascade, built to run on
Cloudflare Workers plus three free-tier managed services, with no new credit
card required anywhere. It exists alongside (not instead of) the
`docker-compose.yml` reference stack at the repo root -- see
[docs/DEPLOYMENT.md](../docs/DEPLOYMENT.md) for the full reasoning on why this
project exists, what it substitutes for Kafka/Redis/Neo4j/Postgres/KServe, and
what guarantees are traded away by doing so.

**Scope of what's built:** one connector (a company IR RSS feed) on a cron
schedule, feeding a pipeline that dedups, resolves the mentioned company to an
ISIN, classifies sentiment, and lands a row in Postgres. S2/S3 LLM
verification and extraction, impact propagation, the review queue, and
additional connectors are not built yet -- see docs/DEPLOYMENT.md for the full
list of what's next.

## One-time account setup (all free, no card)

1. **Neon** -- [neon.tech](https://neon.tech), sign up with GitHub/Google,
   create a project, copy the connection string (Dashboard -> Connection
   Details).
2. **Upstash** -- [upstash.com](https://upstash.com), sign up with
   GitHub/Google, create a Redis database, copy the REST URL and REST token
   (not the Redis protocol URL -- the REST ones, from the database's "REST
   API" tab).
3. **Neo4j Aura** -- [console.neo4j.io](https://console.neo4j.io), sign up,
   create an AuraDB Free instance. Save the connection URI, username, and
   password shown at creation -- the password is shown only once.

Once you have those three, hand me:
- The Neon connection string
- The Upstash Redis REST URL and token
- The Aura connection URI, username, and password
- A real IR RSS feed URL for one company you want to track first

## What I'll do once I have those

```bash
# 1. Create the Hyperdrive config pointing at Neon
npx wrangler hyperdrive create cascade-neon --connection-string="<NEON_CONNECTION_STRING>"
# copy the returned id into wrangler.jsonc's hyperdrive[0].id

# 2. Set secrets (never committed -- these go straight to Cloudflare)
npx wrangler secret put UPSTASH_REDIS_REST_URL
npx wrangler secret put UPSTASH_REDIS_REST_TOKEN
npx wrangler secret put NEO4J_AURA_QUERY_API_URL
npx wrangler secret put NEO4J_AURA_USER
npx wrangler secret put NEO4J_AURA_PASSWORD

# 3. Apply the Postgres migration to Neon
psql "<NEON_CONNECTION_STRING>" -f ../postgres/init/002_cloudflare_sentiment_slice.sql

# 4. Apply Neo4j constraints and seed the security master, pointed at Aura
#    instead of local Neo4j (the loader connects over Bolt directly; Aura
#    accepts neo4j+s:// connections for admin/write work like this)
cd ../neo4j/init && cat 001_constraints.cypher  # apply via Aura's browser console, or cypher-shell
cd ../../services/security_master_loader
python load.py --csv seed_data/security_master_sample.csv \
  --uri "<AURA_CONNECTION_URI>" --user neo4j --password "<AURA_PASSWORD>"

# 5. Fill in the real IR RSS feed URL in wrangler.jsonc's vars, then deploy
cd ../../cloudflare
npx wrangler deploy
```

## Local development

```bash
npm install
cp .dev.vars.example .dev.vars   # fill in real values, gitignored
npm test                         # ported dedup/entity-resolution logic, no network needed
npx wrangler dev                 # local dev server
```

Queues and the AI binding need `--remote` to actually work locally (no local
Kafka-equivalent simulation for Queues consumers triggering the way `wrangler
dev` runs them, and no local model inference for Workers AI):

```bash
npx wrangler dev --remote
```

Hyperdrive, Upstash, and Aura are real network calls even in local dev --
there's no local emulation for any of them, so dev usage does draw down the
free-tier quotas. They're generous enough for this scale of development.

## Verification

Once deployed, trigger the connector manually (no auth on this route yet --
fine for a personal proof-of-life deployment, revisit before it's anything
more):

```bash
curl -X POST https://cascade-pipeline.<your-subdomain>.workers.dev/__test/run-connector
```

Then check:
- **Neon**: `SELECT * FROM cascade.sentiment_pipeline_run ORDER BY written_ts DESC LIMIT 10;`
- **Upstash**: the console should show `dd:seen:*`, `dd:band:*`, and `dd:fp:*`
  keys populated.
- **Worker logs**: `npx wrangler tail`

## Known gaps in this slice

- **R2 isn't wired up.** It needs a one-time "Enable R2" click in the
  Cloudflare dashboard that I can't do via CLI. Raw document archival is
  skipped for now; not essential to prove the pipeline works.
- **Sentiment is binary, not 3-way.** `@cf/huggingface/distilbert-sst-2-int8`
  is SST-2 (positive/negative, movie-review vocabulary), not FinBERT's 3-way
  finance-tuned classification. A real fidelity gap, not a bug.
- **Entity mention detection is a substring scan**, not real NER. It only
  finds companies already seeded into Neo4j Aura by name or alias. Real
  extraction is the S3 LLM's job in the full cascade, not built here.
- **Neo4j Query API response shape is unverified against a live call.** The
  parsing in `src/lib/neo4j-http.ts` follows Neo4j's documented format but
  hasn't been exercised against real Aura traffic yet. Watch `wrangler tail`
  after the first deploy and fix the unwrapping logic if it doesn't match.
