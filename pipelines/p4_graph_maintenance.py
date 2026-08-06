"""P4: Graph maintenance (weekly, per spec section 9).

Security master refresh, relationship validity review, orphan detection,
and integrity checks against Neo4j. Runnable locally via kfp.local (no
Kubernetes needed) against the Docker Compose Neo4j instance -- see
pipelines/README.md.

The security master refresh genuinely reuses services/security_master_loader/
load.py's MERGE_QUERY and CSV parsing rather than duplicating them: they're
imported at module load time (ordinary Python, not inside a traced
pipeline/component function) and baked in as component default parameter
values. This keeps the KFP component itself self-contained -- required for
it to also compile to YAML for real cluster submission, not just run
locally -- while the actual query text and row data are genuinely sourced
from the existing loader, not retyped.
"""

import json
import sys
from pathlib import Path

from kfp import dsl

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from services.security_master_loader.load import MERGE_QUERY, read_rows  # noqa: E402

DEFAULT_SECURITY_MASTER_CSV = str(
    Path(__file__).resolve().parent.parent
    / "services/security_master_loader/seed_data/security_master_sample.csv"
)
_DEFAULT_ROWS_JSON = json.dumps([r.as_params() for r in read_rows(DEFAULT_SECURITY_MASTER_CSV)])


@dsl.component(base_image="python:3.12-slim", packages_to_install=["neo4j==5.24.0"])
def merge_security_master(
    rows_json: str,
    merge_query: str,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
) -> int:
    """Re-runs the security master MERGE. Idempotent by construction
    (MERGE on isin); a real deployment points this at freshly-fetched
    NSE/BSE master data instead of the static seed CSV baked in as the
    default.
    """
    import json as _json

    from neo4j import GraphDatabase

    rows = _json.loads(rows_json)
    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    try:
        with driver.session() as session:
            session.execute_write(lambda tx: tx.run(merge_query, rows=rows))
    finally:
        driver.close()
    return len(rows)


@dsl.component(base_image="python:3.12-slim", packages_to_install=["neo4j==5.24.0"])
def review_relationship_validity(
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    stale_years: int = 3,
) -> str:
    """Flags temporal relationships (SUBSIDIARY_OF, SUPPLIES_TO,
    PROMOTER_OF) still marked valid but untouched in `stale_years` years,
    for manual review. Does NOT auto-expire them: age alone isn't evidence
    a relationship ended, only a real corporate action is (spec section
    6.2). This is a reporting step, not a mutation. Assumes valid_from is
    stored as a Neo4j datetime, per docs/GRAPH_MODEL.md's temporal model.
    """
    import json as _json

    from neo4j import GraphDatabase

    query = """
    MATCH ()-[r:SUBSIDIARY_OF|SUPPLIES_TO|PROMOTER_OF]->()
    WHERE r.valid_to IS NULL
      AND r.valid_from < datetime() - duration({years: $stale_years})
    RETURN type(r) AS rel_type, count(r) AS count
    """
    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    try:
        with driver.session() as session:
            rows = [dict(record) for record in session.run(query, stale_years=stale_years)]
    finally:
        driver.close()
    return _json.dumps(rows)


@dsl.component(base_image="python:3.12-slim", packages_to_install=["neo4j==5.24.0"])
def find_orphan_companies(neo4j_uri: str, neo4j_user: str, neo4j_password: str) -> str:
    """Company nodes with no relationships at all -- usually a loader bug
    or a delisted entity that should be marked inactive rather than left
    dangling with no graph context.
    """
    import json as _json

    from neo4j import GraphDatabase

    query = """
    MATCH (c:Company)
    WHERE NOT (c)--()
    RETURN c.isin AS isin, c.name AS name
    """
    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    try:
        with driver.session() as session:
            rows = [dict(record) for record in session.run(query)]
    finally:
        driver.close()
    return _json.dumps(rows)


@dsl.component(base_image="python:3.12-slim", packages_to_install=["neo4j==5.24.0"])
def check_integrity(neo4j_uri: str, neo4j_user: str, neo4j_password: str) -> str:
    """Companies missing required properties, plus a live read of the
    constraints actually installed (confirms
    neo4j/init/001_constraints.cypher was applied to this instance).
    """
    import json as _json

    from neo4j import GraphDatabase

    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    try:
        with driver.session() as session:
            missing = list(
                session.run("MATCH (c:Company) WHERE c.isin IS NULL OR c.name IS NULL RETURN c.isin AS isin")
            )
            constraints = list(session.run("SHOW CONSTRAINTS"))
    finally:
        driver.close()

    report = {
        "companies_missing_required_properties": len(missing),
        "constraints_installed": len(constraints),
    }
    return _json.dumps(report)


@dsl.pipeline(
    name="p4-graph-maintenance",
    description="Weekly: security master refresh, relationship validity review, orphan detection, integrity checks.",
)
def p4_graph_maintenance_pipeline(
    rows_json: str = _DEFAULT_ROWS_JSON,
    merge_query: str = MERGE_QUERY,
    neo4j_uri: str = "bolt://localhost:7687",
    neo4j_user: str = "neo4j",
    neo4j_password: str = "cascade_local_dev",
    stale_years: int = 3,
) -> None:
    merge_security_master(
        rows_json=rows_json,
        merge_query=merge_query,
        neo4j_uri=neo4j_uri,
        neo4j_user=neo4j_user,
        neo4j_password=neo4j_password,
    )
    review_relationship_validity(
        neo4j_uri=neo4j_uri,
        neo4j_user=neo4j_user,
        neo4j_password=neo4j_password,
        stale_years=stale_years,
    )
    find_orphan_companies(neo4j_uri=neo4j_uri, neo4j_user=neo4j_user, neo4j_password=neo4j_password)
    check_integrity(neo4j_uri=neo4j_uri, neo4j_user=neo4j_user, neo4j_password=neo4j_password)
