# Evaluation

Nothing in Cascade trains a model, so the versioned artifact that gets
evaluated and promoted is a prompt and config combination, not a model
checkpoint. This document covers the golden set methodology, the metric
definitions, and, once they exist, scores against baselines.

## Golden set

At least 300 labeled Indian financial news items and filings, versioned as
JSONL in `golden_set/`, schema-validated, with a labeler and a timestamp on
every item. A 20% split is locked as a test set that prompt/config search never sees
during prompt/config search; this is enforced in code, not by convention.

Each item carries:

- Ground-truth sentiment
- The correct entity and its ISIN
- Event type
- Extracted amounts
- A materiality flag
- Expected propagation targets, for the subset of items used to evaluate
  the graph queries in `docs/GRAPH_MODEL.md` section 6.3

The golden set is built in Phase 2. Until it exists, none of the metrics
below have a number attached. See `golden_set/README.md` for the schema and
current item count.

## Metrics

| Metric | What it measures | Gates promotion |
|---|---|---|
| S1 macro-F1 | FinBERT sentiment classification | Yes |
| S2 agreement + calibration (ECE) | Does the LLM verifier's judgment match ground truth, and is its confidence well calibrated | Yes |
| S3 field-level F1 | Structured extraction accuracy, per field | Yes |
| End-to-end precision on auto-published events | Of events the system auto-published (crossed the confidence gate without review), what fraction were correct | Yes |
| Impact propagation precision@10 | Of the top 10 propagated impacts for an event, how many match expected propagation targets in the golden set | Yes |
| Cost per 1000 articles | GPU time, cache hit contribution, total pipeline cost | Reported, not gating |

A regression beyond a defined threshold on any gating metric means the
candidate prompt/config is **not promoted**. This fails loudly: the evaluation run reports
the regression, and the failure is visible in the evaluation run history in
Postgres (`cascade.evaluation_run`), not just a log line.

## Baselines

Not yet measured. Phase 3 (models running locally against the golden set)
is where the first baseline numbers come from, and this document gets
updated with FinBERT's macro-F1 on Indian financial vocabulary specifically
called out, since it was trained largely on US financial text and may
underperform here. If it does, the plan per the spec is to report the
measured gap and ask before switching models, not to switch silently.

## Testing the gate

The promotion gate is only meaningful if it has been observed to fire. Per
the build order, Phase 8 includes deliberately shipping a bad prompt (one
expected to regress a gating metric) and confirming the evaluation blocks its
promotion. That test, and its result, will be recorded here once it has
run.

## Prompt/config search (planned)

A plain script, not a tuning platform. Search space: prompt template variant, temperature, few-shot count, and
tau (the S1-to-S2 skip threshold). Objective is
`end_to_end_F1 - lambda * normalized_cost`. The Pareto frontier across that
search, once it has been run, is reported here rather than a single winning
config, since the cost/quality trade-off is a decision for whoever is
setting the serving config, not something to collapse into one number
upstream.
