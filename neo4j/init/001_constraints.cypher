// Constraints and indexes for the Cascade entity graph.
// Run before any data loads. See docs/GRAPH_MODEL.md for the full schema
// and the queries that justify keeping Neo4j in this stack at all.

CREATE CONSTRAINT company_isin IF NOT EXISTS
  FOR (c:Company) REQUIRE c.isin IS UNIQUE;

CREATE CONSTRAINT person_id IF NOT EXISTS
  FOR (p:Person) REQUIRE p.person_id IS UNIQUE;

CREATE CONSTRAINT event_hash IF NOT EXISTS
  FOR (e:Event) REQUIRE e.content_hash IS UNIQUE;

CREATE CONSTRAINT event_id IF NOT EXISTS
  FOR (e:Event) REQUIRE e.event_id IS UNIQUE;

CREATE CONSTRAINT article_hash IF NOT EXISTS
  FOR (a:Article) REQUIRE a.content_hash IS UNIQUE;

CREATE CONSTRAINT sector_name IF NOT EXISTS
  FOR (s:Sector) REQUIRE s.name IS UNIQUE;

CREATE CONSTRAINT filing_id IF NOT EXISTS
  FOR (f:Filing) REQUIRE f.filing_id IS UNIQUE;

CREATE INDEX event_published IF NOT EXISTS
  FOR (e:Event) ON (e.published_ts);

CREATE INDEX company_sector IF NOT EXISTS
  FOR (c:Company) ON (c.sector);

CREATE FULLTEXT INDEX company_names IF NOT EXISTS
  FOR (c:Company) ON EACH [c.name];

// Relationship property indexes used by the temporal validity filter that
// every traversal in docs/GRAPH_MODEL.md section 6.3 applies:
//   WHERE r.valid_from <= $as_of AND (r.valid_to IS NULL OR r.valid_to > $as_of)
CREATE INDEX subsidiary_of_valid_from IF NOT EXISTS
  FOR ()-[r:SUBSIDIARY_OF]-() ON (r.valid_from);

CREATE INDEX supplies_to_valid_from IF NOT EXISTS
  FOR ()-[r:SUPPLIES_TO]-() ON (r.valid_from);

CREATE INDEX promoter_of_valid_from IF NOT EXISTS
  FOR ()-[r:PROMOTER_OF]-() ON (r.valid_from);
