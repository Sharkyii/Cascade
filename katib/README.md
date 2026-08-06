# Katib

Search over prompt template variant, temperature, few-shot count, and tau
(the S1-to-S2 skip threshold), objective `end_to_end_F1 - lambda *
normalized_cost`, per spec section 9.

## What's real here

**`objective.py`** -- the actual trial objective function. Genuinely
testable standalone, no Katib and no Kubernetes cluster required:

```bash
pip install -r ../pipelines/requirements.txt
python objective.py --prompt-template-variant s2_verifier/v0.1.0 \
    --temperature 0.7 --few-shot-count 3 --tau 0.85
```

It calls P2's real evaluation pipeline function
(`pipelines/p2_evaluation.py`) to get `end_to_end_F1` and combines it with
a documented cost proxy. Run today against the empty golden set, it
correctly refuses to print a fabricated score and exits non-zero instead
-- the same "don't invent a number" discipline as the rest of this repo's
evaluation code.

**`experiment.yaml`** -- a real, valid Katib `Experiment` custom resource
matching that search space and objective.

## What's not real, and why

This is a genuine split, not a shortcut: **Kubeflow Pipelines has
`kfp.local`, a documented, supported way to run real pipeline code without
a cluster. Katib does not have an equivalent.** Katib is a Kubernetes
controller -- the `Experiment` CRD only means something once it's applied
to a cluster with the Katib operator installed and watching for it. There
is no local Katib runtime to fall back to.

So `experiment.yaml` is a real artifact (valid schema, real search space,
references the real objective script), but actually running the search it
describes needs an actual Kubernetes cluster with Kubeflow/Katib
installed -- which is out of scope for this project's local Docker
Compose stack, per the spec's own build order (Katib is Phase 10, after a
running model cascade and a populated golden set both exist, neither of
which is true yet).

`experiment.yaml`'s trial container image (`cascade/katib-objective:latest`)
also hasn't been built or pushed anywhere -- there's nowhere to run it
without a cluster to submit it to.
