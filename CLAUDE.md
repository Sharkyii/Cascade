# Claude Code project notes

This file is read automatically by Claude Code at the start of a session in this
repository. It complements [AGENTS.md](AGENTS.md), which has the full set of project
rules and conventions and applies regardless of which agent is working here. Read
AGENTS.md first; this file only adds the things that are specific to working with
Claude Code on this codebase.

## Where to start

If you're picking this project up cold, read in this order:
1. `README.md` for the shape of the system.
2. `AGENTS.md` for the rules that govern every change.
3. `docs/ARCHITECTURE.md` for the data flow and why each store exists.
4. Whichever `services/<name>/` directory you're about to touch.

The original project spec (the full document this repo was scaffolded from) has more
detail than any single doc here reproduces, particularly on Kafka partitioning
trade-offs, the Redis prefix design, and the graph queries that justify Neo4j. If a
design question isn't answered in `docs/`, that's a sign the doc is incomplete, not
that the constraint doesn't exist. Ask before assuming it's fine to skip.

## Local dev loop

```bash
docker compose up -d        # Kafka, Schema Registry, Redis, Neo4j, Postgres, MinIO
docker compose ps           # confirm everything is healthy before testing against it
docker compose logs -f <service>
docker compose down -v      # tear down and drop volumes when you need a clean slate
```

Service-level tests should not require the Compose stack to be running:

```bash
cd services
pip install -r requirements.txt
pytest -v
```

Integration tests that do need the stack live under `services/<name>/tests/integration/`
(create this convention as those tests get written) and should be skipped by default in
CI unless the stack is explicitly brought up first.

## How to work in this repo

- This is infrastructure-heavy work. Before editing a docker-compose service, a Neo4j
  constraint, or a Kafka topic config, check whether another part of the stack depends
  on the current shape (a topic's partition count, a constraint another service
  assumes exists) before changing it.
- When you touch a Kafka topic's schema, check `schemas/avro/` for the existing
  version and confirm the change is additive. If it isn't, it's a new topic version,
  not an edit to the existing schema file.
- When you add a Redis key, it belongs under an existing prefix (`dd:`, `ent:`, `inf:`,
  `rl:`/`fetch:`, `rq:`) or a new one with its own eviction policy documented in
  `docs/ARCHITECTURE.md`. Don't add an undifferentiated key that could collide with
  another job's keyspace.
- Report real numbers when you have them (dedup ratio, cache hit rate, latency,
  partition skew). Don't write "this should work well" in a doc where a measured
  number is expected instead.
- Keep commits scoped to one phase of work at a time where practical, mirroring the
  build order in the spec. It makes it much easier to tell later which phase a given
  piece of infrastructure came from.

## Things to double check before pushing

- `docker compose config` parses cleanly.
- New or changed Avro schemas are valid and backward compatible with what's already
  registered.
- `neo4j/init/` constraints still apply cleanly against an empty database.
- Unit tests in `services/` pass without the Compose stack running.
- No prompt text has been inlined into application code; it belongs in `prompts/`.
