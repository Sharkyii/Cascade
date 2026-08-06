"""Run a Kubeflow Pipeline locally via kfp.local -- no Kubernetes cluster
needed. Also compiles it to YAML first, which is the concrete proof each
pipeline is valid KFP and not just Python functions that happen to be
decorated.

Usage:
    python pipelines/run_local.py p4_graph_maintenance
    python pipelines/run_local.py p1_backfill
    python pipelines/run_local.py p5_graph_rebuild
    python pipelines/run_local.py p2_evaluation
    python pipelines/run_local.py p3_feedback

Run from the repo root so the default local connection strings
(localhost:9092, bolt://localhost:7687, postgresql://localhost:5432/...)
match docker-compose.yml.
"""

import argparse
import importlib
import sys
from pathlib import Path

from kfp import compiler, local

PIPELINES = {
    "p1_backfill": "p1_backfill_pipeline",
    "p2_evaluation": "p2_evaluation_pipeline",
    "p3_feedback": "p3_feedback_pipeline",
    "p4_graph_maintenance": "p4_graph_maintenance_pipeline",
    "p5_graph_rebuild": "p5_graph_rebuild_pipeline",
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pipeline", choices=sorted(PIPELINES))
    parser.add_argument(
        "--runner",
        choices=["subprocess", "docker"],
        default="subprocess",
        help="SubprocessRunner (default, no Docker needed for the component itself) or DockerRunner.",
    )
    parser.add_argument("--compile-only", action="store_true", help="Only compile to YAML, don't run.")
    args = parser.parse_args()

    module = importlib.import_module(f"pipelines.{args.pipeline}")
    pipeline_fn = getattr(module, PIPELINES[args.pipeline])

    out_dir = Path(__file__).resolve().parent / "compiled"
    out_dir.mkdir(exist_ok=True)
    yaml_path = out_dir / f"{args.pipeline}.yaml"
    compiler.Compiler().compile(pipeline_fn, str(yaml_path))
    print(f"compiled: {yaml_path}")

    if args.compile_only:
        return

    runner = local.DockerRunner() if args.runner == "docker" else local.SubprocessRunner()
    local.init(runner=runner, pipeline_root=str(out_dir / "local_outputs"))

    print(f"running {args.pipeline} locally via kfp.local ({args.runner} runner)...")
    pipeline_fn()
    print("done.")


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    main()
