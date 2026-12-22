"""Production Neo4j wiring for entity resolution: the `graph_fulltext_lookup`
and `fuzzy_candidates_lookup` callables services/entity_resolution/resolver.py's
`resolve()` expects as the second and third steps of its chain (spec
section 8.2). Queries the `company_names` fulltext index created in
neo4j/init/001_constraints.cypher.
"""

from __future__ import annotations

import os

from neo4j import Driver, GraphDatabase


def driver_from_env() -> Driver:
    return GraphDatabase.driver(
        os.environ.get("NEO4J_URI", "bolt://localhost:7687"),
        auth=(
            os.environ.get("NEO4J_USER", "neo4j"),
            os.environ.get("NEO4J_PASSWORD", "cascade_local_dev"),
        ),
        # Fail fast when Neo4j is down so each message degrades in seconds
        # rather than waiting on the 30s/60s driver defaults.
        connection_timeout=5.0,
        connection_acquisition_timeout=10.0,
    )


def graph_fulltext_lookup(driver: Driver, normalized_name: str) -> str | None:
    """Best single match on the fulltext index. Used as resolver.resolve()'s
    second step (0.95 confidence on a hit)."""
    query = """
    CALL db.index.fulltext.queryNodes('company_names', $search_text) YIELD node, score
    RETURN node.isin AS isin
    ORDER BY score DESC LIMIT 1
    """
    with driver.session() as session:
        record = session.run(query, search_text=normalized_name).single()
    return record["isin"] if record else None


def fuzzy_candidates_lookup(driver: Driver, normalized_name: str) -> list[tuple[str, str]]:
    """Widens the same fulltext query to several candidates for
    resolver.resolve()'s local Levenshtein re-scoring (its third, fuzzy
    step)."""
    query = """
    CALL db.index.fulltext.queryNodes('company_names', $search_text) YIELD node, score
    RETURN node.name AS name, node.isin AS isin
    ORDER BY score DESC LIMIT 5
    """
    with driver.session() as session:
        records = list(session.run(query, search_text=normalized_name))
    return [(r["name"], r["isin"]) for r in records]


def find_mention(driver: Driver, text: str) -> str | None:
    """Simplified "mention detection": does any known company name or
    alias appear as a substring of this text? Real NER/extraction is the
    S3 LLM's job in the full cascade, which doesn't exist yet in this
    project -- this stands in for it by checking against what's already
    seeded in the graph (services/security_master_loader). Returns the
    matched name, which then goes through resolve()'s normal
    cache -> graph -> fuzzy chain; this only answers "what should I try
    to resolve," not "what's its ISIN." Same approach as the Cloudflare
    deployment's makeMentionLookup (cloudflare/src/lib/neo4j-http.ts).
    """
    query = """
    MATCH (c:Company)
    WHERE any(alias IN c.aliases + [c.name] WHERE toLower($text) CONTAINS toLower(alias))
    RETURN c.name AS name
    LIMIT 1
    """
    with driver.session() as session:
        record = session.run(query, text=text).single()
    return record["name"] if record else None


def make_lookups(driver: Driver):
    """Returns (graph_fulltext_lookup, fuzzy_candidates_lookup) closures
    over `driver`, for passing directly into resolver.resolve()."""

    def _graph_lookup(normalized_name: str) -> str | None:
        return graph_fulltext_lookup(driver, normalized_name)

    def _fuzzy_lookup(normalized_name: str) -> list[tuple[str, str]]:
        return fuzzy_candidates_lookup(driver, normalized_name)

    return _graph_lookup, _fuzzy_lookup
