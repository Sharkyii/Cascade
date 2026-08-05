# Graph model

Neo4j is only justified in this system if it answers queries that are
genuinely painful in SQL: variable-depth traversal, path finding, and
neighbourhood aggregation. This document has the schema, the five queries
that are supposed to justify keeping it, and, once they've been run against
real data, their measured latencies. If that last part never gets filled
in, that is itself the finding: it means the graph didn't earn its place.

## Nodes

```
(:Company   {isin, symbol, name, sector, industry, mcap_band})
(:Person    {person_id, name, din})          // directors, promoters
(:Event     {event_id, type, published_ts, event_ts, confidence, content_hash})
(:Article   {content_hash, url, source, published_ts, cluster_id})
(:Sector    {name})
(:Filing    {filing_id, type, filed_ts})
```

## Relationships

```
(:Company)-[:SUBSIDIARY_OF {stake_pct, valid_from, valid_to}]->(:Company)
(:Company)-[:SUPPLIES_TO {disclosed_in, valid_from, valid_to}]->(:Company)
(:Company)-[:COMPETES_WITH]->(:Company)
(:Company)-[:IN_SECTOR]->(:Sector)
(:Person)-[:DIRECTOR_OF {from, to}]->(:Company)
(:Person)-[:PROMOTER_OF {holding_pct, pledged_pct, valid_from, valid_to}]->(:Company)
(:Event)-[:ABOUT {role}]->(:Company)        // role: subject | mentioned
(:Event)-[:EXTRACTED_FROM]->(:Article)
(:Event)-[:PROPAGATES_TO {hops, decay}]->(:Company)
```

## Constraints and indexes

Applied before any data loads; see `neo4j/init/001_constraints.cypher`.

```cypher
CREATE CONSTRAINT company_isin IF NOT EXISTS
  FOR (c:Company) REQUIRE c.isin IS UNIQUE;
CREATE CONSTRAINT event_hash IF NOT EXISTS
  FOR (e:Event) REQUIRE e.content_hash IS UNIQUE;
CREATE INDEX event_published IF NOT EXISTS
  FOR (e:Event) ON (e.published_ts);
CREATE FULLTEXT INDEX company_names IF NOT EXISTS
  FOR (c:Company) ON EACH [c.name];
```

## Temporal modelling

Corporate relationships change: a subsidiary gets divested, a director
resigns, promoter pledging moves every quarter. Relationship properties are
never overwritten in place. Instead, every temporal relationship carries a
validity interval:

```
(:Company)-[:SUBSIDIARY_OF {stake_pct, valid_from, valid_to}]->(:Company)
```

`valid_to = null` means currently valid. Every traversal that cares about
relationship state as of a point in time filters on it:

```cypher
WHERE r.valid_from <= $as_of AND (r.valid_to IS NULL OR r.valid_to > $as_of)
```

`$as_of` is always `published_ts`, not `ingested_ts` or wall-clock time.
Filtering on the wrong timestamp here is exactly the kind of leakage that
would make a historical evaluation look better than the system actually
performs live: it would let the graph "know" about a relationship change
that, at the time the news broke, hadn't happened yet.

## The queries that justify the graph

These are the deliverable, not the schema. Each needs to run against real
graph data before this document is complete; latencies below are
placeholders until Phase 5 (graph write path) lands and they can actually
be measured.

### 1. Impact propagation

The core feature: a negative event at a supplier propagates to its
customers, with confidence decaying by hop.

```cypher
MATCH path = (e:Event {event_id: $id})-[:ABOUT]->(:Company)
             -[:SUPPLIES_TO|SUBSIDIARY_OF*1..3]-(affected:Company)
WHERE ALL(r IN relationships(path) WHERE
        r.valid_from <= e.published_ts
        AND (r.valid_to IS NULL OR r.valid_to > e.published_ts))
RETURN affected.isin,
       length(path) AS hops,
       e.confidence * (0.5 ^ (length(path)-1)) AS propagated_confidence
ORDER BY propagated_confidence DESC
```

Depth is capped at 3 hops. Beyond that, propagated confidence decays past
the point of being a meaningful signal (0.5^3 = 0.125 of the original, on
top of whatever entity and extraction confidence already discounted it),
and hub nodes with high fan-out would otherwise pull in a large fraction
of the market on every event. Fanout is capped alongside depth for the
same hub-node reason; both caps are enforced in the query that emits to
`news.impacts.v1`, not just documented here.

**Measured latency:** not yet measured (requires Phase 5 data).

### 2. Common-director / interlocking board detection

Shortest path between two companies through `:Person` nodes, for
related-party flagging.

```cypher
MATCH path = shortestPath(
  (a:Company {isin: $isin_a})-[:DIRECTOR_OF|PROMOTER_OF*..4]-(b:Company {isin: $isin_b})
)
RETURN path
```

**Measured latency:** not yet measured.

### 3. Sector contagion

Neighbourhood aggregation: count negative events across a sector's
companies in a rolling window, flag when it exceeds a baseline.

```cypher
MATCH (s:Sector {name: $sector})<-[:IN_SECTOR]-(c:Company)<-[:ABOUT]-(e:Event)
WHERE e.published_ts >= $window_start
  AND e.published_ts < $window_end
  AND e.sentiment = 'negative'
RETURN s.name, count(e) AS negative_event_count
```

**Measured latency:** not yet measured. Baseline threshold for "exceeds
normal" is also not yet defined; that requires a distribution of this
count over historical windows, which needs Phase 2's golden set and some
backfilled history.

### 4. Entity disambiguation by context

When a name like "Bajaj" is ambiguous between several listed entities,
score candidates by graph proximity to other entities confidently
mentioned in the same article.

```cypher
MATCH (candidate:Company)
WHERE candidate.name CONTAINS $ambiguous_fragment
OPTIONAL MATCH (candidate)-[:IN_SECTOR|SUBSIDIARY_OF|SUPPLIES_TO*1..2]-(confident:Company)
WHERE confident.isin IN $confidently_resolved_isins_in_article
RETURN candidate.isin, count(DISTINCT confident) AS proximity_score
ORDER BY proximity_score DESC
```

**Measured latency:** not yet measured.

### 5. Promoter pledge cascade

Traverse `:PROMOTER_OF` relationships where `pledged_pct` is high and the
underlying company has a recent negative event.

```cypher
MATCH (p:Person)-[r:PROMOTER_OF]->(c:Company)<-[:ABOUT]-(e:Event)
WHERE r.valid_from <= e.published_ts
  AND (r.valid_to IS NULL OR r.valid_to > e.published_ts)
  AND r.pledged_pct >= $pledge_threshold
  AND e.sentiment = 'negative'
  AND e.published_ts >= $window_start
RETURN p.name, c.isin, r.pledged_pct, e.event_id
ORDER BY r.pledged_pct DESC
```

**Measured latency:** not yet measured.

## Write path

- Kafka consumer batches writes into transactions of roughly 500 events.
  Single-event transactions won't keep up with sustained throughput.
- `MERGE` on unique keys only (`isin`, `content_hash`, `event_id`), never
  on a full property map. Merging on a full map creates a duplicate node
  the moment any property differs between two writes for what should be
  the same entity.
- Writes are ordered to avoid deadlocks: nodes before relationships, sorted
  by ID within a batch.
- `Neo.TransientError` retries with backoff. `Neo.ClientError` goes to the
  DLQ rather than retrying, since retrying a client error just repeats the
  same failure.
- Neo4j is derived state. It must be fully rebuildable by replaying
  `news.events.v1`. The rebuild job (P5) and its test (wipe Neo4j, replay,
  confirm the graph matches) land in Phase 5, alongside this write path.

## What does not go in Neo4j

Full article text, embeddings, raw payloads, and high-frequency
append-only logs. Those belong in Postgres or object storage. The graph
holds entities, relationships, and event metadata, kept small enough that
it fits in the page cache; that's part of what keeps the traversal queries
above fast.
