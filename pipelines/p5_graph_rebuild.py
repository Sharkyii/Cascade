"""P5: Graph rebuild (manual / DR, per spec section 9).

Wipes and replays the event graph. In the local reference design,
news.events.v1's role is played by cascade.event_audit_log in Postgres
(see docs/ARCHITECTURE.md); Neo4j is derived state that must be fully
rebuildable from it (spec sections 6.4 and 7). This pipeline is the proof
of that: wipe :Event/:Article nodes, replay every row from Postgres, MERGE
them back into Neo4j on content_hash.

:Company/:Person/:Sector nodes are NOT wiped -- those are security-master
reference data owned by P4, not derived from the event log.

Runnable locally via kfp.local against the Docker Compose Neo4j and
Postgres -- see pipelines/README.md. cascade.event_audit_log is empty
until the streaming spine (Phase 4) writes to it for real, so this
pipeline is verified against a couple of fixture rows inserted for that
purpose; see pipelines/README.md "Verifying P5" for the exact steps.
"""

from kfp import dsl

WIPE_EVENTS_QUERY = "MATCH (e:Event) DETACH DELETE e"
WIPE_ARTICLES_QUERY = "MATCH (a:Article) DETACH DELETE a"

REPLAY_QUERY = """
UNWIND $rows AS row
MERGE (a:Article {content_hash: row.content_hash})
  ON CREATE SET a.url = row.source_url, a.published_ts = row.published_ts
MERGE (e:Event {content_hash: row.content_hash})
  ON CREATE SET
    e.event_id = row.event_id,
    e.type = row.event_type,
    e.published_ts = row.published_ts,
    e.confidence = row.confidence
  ON MATCH SET
    e.event_id = row.event_id,
    e.type = row.event_type,
    e.published_ts = row.published_ts,
    e.confidence = row.confidence
MERGE (e)-[:EXTRACTED_FROM]->(a)
MERGE (c:Company {isin: row.primary_isin})
MERGE (e)-[:ABOUT {role: 'subject'}]->(c)
"""


@dsl.component(base_image="python:3.12-slim", packages_to_install=["neo4j==5.24.0"])
def wipe_event_graph(
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    wipe_events_query: str,
    wipe_articles_query: str,
) -> None:
    from neo4j import GraphDatabase

    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    try:
        with driver.session() as session:
            session.run(wipe_events_query)
            session.run(wipe_articles_query)
    finally:
        driver.close()


@dsl.component(
    base_image="python:3.12-slim",
    packages_to_install=["neo4j==5.24.0", "psycopg[binary]==3.2.1"],
)
def replay_events_from_postgres(
    postgres_dsn: str,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    replay_query: str,
) -> int:
    import psycopg
    from neo4j import GraphDatabase

    with psycopg.connect(postgres_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT content_hash, event_id, primary_isin, event_type, confidence,
                   published_ts, COALESCE(source_urls[1], '') AS source_url
            FROM cascade.event_audit_log
            """
        )
        columns = [desc[0] for desc in cur.description]
        rows = [dict(zip(columns, row)) for row in cur.fetchall()]

    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    try:
        with driver.session() as session:
            if rows:
                session.execute_write(lambda tx: tx.run(replay_query, rows=rows))
    finally:
        driver.close()

    return len(rows)


@dsl.pipeline(
    name="p5-graph-rebuild",
    description="Manual/DR: wipe and replay the event graph from Postgres.",
)
def p5_graph_rebuild_pipeline(
    postgres_dsn: str = "postgresql://cascade:cascade_local_dev@localhost:5432/cascade",
    neo4j_uri: str = "bolt://localhost:7687",
    neo4j_user: str = "neo4j",
    neo4j_password: str = "cascade_local_dev",
) -> None:
    wipe_task = wipe_event_graph(
        neo4j_uri=neo4j_uri,
        neo4j_user=neo4j_user,
        neo4j_password=neo4j_password,
        wipe_events_query=WIPE_EVENTS_QUERY,
        wipe_articles_query=WIPE_ARTICLES_QUERY,
    )
    replay_events_from_postgres(
        postgres_dsn=postgres_dsn,
        neo4j_uri=neo4j_uri,
        neo4j_user=neo4j_user,
        neo4j_password=neo4j_password,
        replay_query=REPLAY_QUERY,
    ).after(wipe_task)
