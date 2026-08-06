"""P2: Evaluation (prompt/model config change + nightly, per spec section 9).

Golden set -> metrics -> promotion signal. The plumbing here is real: it
reads golden_set/items.jsonl (schema per golden_set/schema.json), computes
a metric, and writes a real row to cascade.evaluation_run either way.

What's NOT real: there's no running model cascade anywhere in this project
yet (KServe isn't deployed; the Cloudflare deployment only does sentiment
classification, not a comparable end-to-end cascade). The "predict" step
below is an honestly-labeled placeholder standing in for that -- it does
not fabricate a score. golden_set/items.jsonl is empty today (see
golden_set/README.md); running this pipeline against that reports zero
items evaluated plainly, rather than inventing a metric.

Runnable locally via kfp.local against the Docker Compose Postgres. See
pipelines/README.md.
"""

from pathlib import Path

from kfp import dsl

DEFAULT_GOLDEN_SET_PATH = str(Path(__file__).resolve().parent.parent / "golden_set" / "items.jsonl")


@dsl.component(base_image="python:3.12-slim")
def load_golden_set(golden_set_path: str, locked_test_split_only: bool = False) -> str:
    import json as _json
    import os

    items = []
    if os.path.exists(golden_set_path):
        with open(golden_set_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                item = _json.loads(line)
                if locked_test_split_only and not item.get("is_locked_test_split"):
                    continue
                items.append(item)
    return _json.dumps(items)


@dsl.component(base_image="python:3.12-slim")
def placeholder_predict(items_json: str) -> str:
    """STUB: stands in for the not-yet-built model cascade (S1/S2/S3).
    Always predicts "neutral" -- a deliberately naive placeholder, not a
    real model, so nobody mistakes its output for a measured score. It
    exists so the evaluation plumbing (metric computation, writing to
    cascade.evaluation_run) is provably real and testable even though
    there's nothing to genuinely evaluate yet.
    """
    import json as _json

    items = _json.loads(items_json)
    predictions = [
        {
            "item_id": item["item_id"],
            "predicted_sentiment": "neutral",
            "predicted_isin": None,
            "predicted_event_type": None,
        }
        for item in items
    ]
    return _json.dumps(predictions)


@dsl.component(base_image="python:3.12-slim", packages_to_install=["psycopg[binary]==3.2.1"])
def compute_metrics_and_record(
    items_json: str,
    predictions_json: str,
    postgres_dsn: str,
    model_version: str,
    prompt_version: str,
) -> str:
    import json as _json
    from datetime import datetime, timezone

    import psycopg

    items = _json.loads(items_json)
    predictions = {p["item_id"]: p for p in _json.loads(predictions_json)}

    total = len(items)
    correct_sentiment = 0
    for item in items:
        pred = predictions.get(item["item_id"])
        if pred and item.get("expected_sentiment") == pred.get("predicted_sentiment"):
            correct_sentiment += 1
    s1_accuracy = (correct_sentiment / total) if total else None

    started_ts = datetime.now(timezone.utc)
    with psycopg.connect(postgres_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO cascade.evaluation_run
              (model_version, prompt_version, s1_macro_f1, promoted, triggered_by, started_ts, finished_ts)
            VALUES (%s, %s, %s, %s, %s, %s, now())
            RETURNING run_id
            """,
            (model_version, prompt_version, s1_accuracy, False, "pipelines.p2_evaluation", started_ts),
        )
        run_id = cur.fetchone()[0]
        conn.commit()

    if total == 0:
        message = (
            f"evaluation_run {run_id}: golden_set/items.jsonl has 0 items. "
            "Nothing to evaluate yet (see golden_set/README.md); row recorded with no score."
        )
    else:
        message = (
            f"evaluation_run {run_id}: {total} item(s), placeholder-model sentiment "
            f"accuracy {s1_accuracy:.2f} (not a real model score -- see this module's docstring)"
        )
    print(message)
    return message


@dsl.pipeline(
    name="p2-evaluation",
    description="Golden set -> metrics -> promotion signal. Real plumbing; prediction step is an honest placeholder pending the model cascade.",
)
def p2_evaluation_pipeline(
    golden_set_path: str = DEFAULT_GOLDEN_SET_PATH,
    postgres_dsn: str = "postgresql://cascade:cascade_local_dev@localhost:5432/cascade",
    model_version: str = "placeholder-v0",
    prompt_version: str = "placeholder-v0",
    locked_test_split_only: bool = True,
) -> None:
    items_task = load_golden_set(golden_set_path=golden_set_path, locked_test_split_only=locked_test_split_only)
    predictions_task = placeholder_predict(items_json=items_task.output)
    compute_metrics_and_record(
        items_json=items_task.output,
        predictions_json=predictions_task.output,
        postgres_dsn=postgres_dsn,
        model_version=model_version,
        prompt_version=prompt_version,
    )
