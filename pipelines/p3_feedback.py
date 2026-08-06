"""P3: Feedback (daily, per spec section 9).

Review decisions -> golden set -> trigger P2. Reads
cascade.review_decision for approved corrections and reports what it
found, then triggers P2 by calling its pipeline function directly (a
local orchestration detail -- this doesn't change what P2 does).

Known, documented gap: it does NOT fabricate golden set entries.
golden_set/schema.json requires non-empty title, body, and source_url on
every item, but cascade.event_audit_log doesn't retain article title or
body text -- by design, per docs/GRAPH_MODEL.md's storage principle that
full article text belongs in object storage, not Postgres. Appending a
review decision to the golden set for real needs that original text (from
R2/MinIO once raw archival is wired up), which this pipeline doesn't have
access to yet. Until then, this step reports approved corrections found
rather than writing schema-violating or fabricated entries.

Runnable locally via kfp.local against the Docker Compose Postgres. See
pipelines/README.md.
"""

from pathlib import Path

from kfp import dsl, local

from pipelines.p2_evaluation import p2_evaluation_pipeline

DEFAULT_GOLDEN_SET_PATH = str(Path(__file__).resolve().parent.parent / "golden_set" / "items.jsonl")


@dsl.component(base_image="python:3.12-slim", packages_to_install=["psycopg[binary]==3.2.1"])
def fetch_approved_corrections(postgres_dsn: str) -> str:
    """cascade.review_decision has no "already exported to golden set"
    flag yet, so a real daily P3 run would re-fetch the same historical
    decisions every time. Flagged here rather than silently worked
    around; a real implementation needs that flag (or a
    last-exported-ts watermark) before this can run unattended.
    """
    import json as _json

    import psycopg

    query = """
    SELECT rd.review_id, rd.content_hash, rd.decision, rd.corrected_fields,
           eal.primary_isin, eal.event_type
    FROM cascade.review_decision rd
    JOIN cascade.event_audit_log eal ON eal.content_hash = rd.content_hash
    WHERE rd.decision IN ('approve', 'correct')
    ORDER BY rd.decided_ts
    """
    with psycopg.connect(postgres_dsn) as conn, conn.cursor() as cur:
        cur.execute(query)
        columns = [d[0] for d in cur.description]
        rows = [dict(zip(columns, row)) for row in cur.fetchall()]
    return _json.dumps(rows, default=str)


@dsl.component(base_image="python:3.12-slim")
def report_corrections(corrections_json: str) -> str:
    import json as _json

    corrections = _json.loads(corrections_json)
    if not corrections:
        message = "0 approved review decisions found. Nothing to feed back into the golden set today."
    else:
        message = (
            f"{len(corrections)} approved review decision(s) found, covering "
            f"{len({c['primary_isin'] for c in corrections})} distinct ISIN(s). "
            "Not appended to golden_set/items.jsonl: article title/body text isn't "
            "retained in cascade.event_audit_log (see this module's docstring)."
        )
    print(message)
    return message


@dsl.pipeline(
    name="p3-feedback",
    description="Daily: review decisions -> golden set -> trigger P2.",
)
def p3_feedback_pipeline(
    postgres_dsn: str = "postgresql://cascade:cascade_local_dev@localhost:5432/cascade",
) -> None:
    corrections_task = fetch_approved_corrections(postgres_dsn=postgres_dsn)
    report_corrections(corrections_json=corrections_task.output)


def run_p3_then_trigger_p2(
    postgres_dsn: str = "postgresql://cascade:cascade_local_dev@localhost:5432/cascade",
) -> None:
    """Plain Python entry point (not a KFP component) implementing the
    spec's "review decisions -> golden set -> trigger P2" relationship:
    run P3, then call P2's pipeline function directly. Requires
    kfp.local.init() to already have been called in this process -- see
    pipelines/run_local.py, which is the intended way to invoke this.
    """
    p3_feedback_pipeline(postgres_dsn=postgres_dsn)
    p2_evaluation_pipeline(postgres_dsn=postgres_dsn)


if __name__ == "__main__":
    local.init(runner=local.SubprocessRunner())
    run_p3_then_trigger_p2()
