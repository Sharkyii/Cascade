"""Katib trial objective for the prompt/config search in spec section 9.

Search space: prompt template variant, temperature, few-shot count, and
tau (S1-to-S2 skip threshold). Objective: end_to_end_F1 - lambda *
normalized_cost.

This is what a Katib Trial's Job actually runs (see experiment.yaml's
trialSpec) -- and unlike the Experiment CRD itself, it's genuinely
testable standalone, without Katib or a Kubernetes cluster: it just calls
P2's real evaluation pipeline function and prints a score. See README.md
for the real-vs-needs-a-cluster split.

    python katib/objective.py --prompt-template-variant s2_verifier/v0.1.0 \
        --temperature 0.7 --few-shot-count 3 --tau 0.85
"""

import argparse
import sys
from pathlib import Path

LAMBDA = 0.1  # cost weight from spec section 9's objective; not yet tuned
MAX_FEW_SHOT_COUNT = 8  # normalization bound, matches experiment.yaml's feasible space


def normalized_cost(few_shot_count: int) -> float:
    """Placeholder cost proxy: more few-shot examples means more input
    tokens per call, so cost scales with few_shot_count until real
    per-request cost tracking exists (docs/COST.md). Temperature doesn't
    meaningfully change token cost; tau would (fewer S2 calls), but
    measuring that needs the model cascade actually running, which
    doesn't exist yet, so it's not included here.
    """
    return few_shot_count / MAX_FEW_SHOT_COUNT


def end_to_end_f1() -> float | None:
    """Runs P2's real evaluation pipeline and reads back the resulting
    s1_macro_f1. Returns None if there's nothing to evaluate yet (empty
    golden set) -- callers must handle that explicitly, not substitute a
    number.
    """
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from kfp import local

    from pipelines.p2_evaluation import p2_evaluation_pipeline

    local.init(runner=local.SubprocessRunner())
    p2_evaluation_pipeline()

    import psycopg

    with psycopg.connect("postgresql://cascade:cascade_local_dev@localhost:5432/cascade") as conn, conn.cursor() as cur:
        cur.execute("SELECT s1_macro_f1 FROM cascade.evaluation_run ORDER BY run_id DESC LIMIT 1")
        row = cur.fetchone()
    return row[0] if row and row[0] is not None else None


def objective(few_shot_count: int) -> float | None:
    f1 = end_to_end_f1()
    if f1 is None:
        return None
    return f1 - LAMBDA * normalized_cost(few_shot_count)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prompt-template-variant", required=True)
    parser.add_argument("--temperature", type=float, required=True)
    parser.add_argument("--few-shot-count", type=int, required=True)
    parser.add_argument("--tau", type=float, required=True)
    args = parser.parse_args()

    score = objective(args.few_shot_count)
    if score is None:
        print(
            "golden_set/items.jsonl is empty -- nothing to score yet, see golden_set/README.md",
            file=sys.stderr,
        )
        sys.exit(1)

    # Katib's StdOut metrics collector parses "metricName=value" lines.
    print(f"composite_score={score}")


if __name__ == "__main__":
    main()
