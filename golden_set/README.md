# Golden set

Labeled Indian financial news items and filings, used to evaluate the
model cascade and the impact propagation queries. Built in Phase 2 of the
build order; nothing in this pipeline is evaluated against real numbers
until it exists.

## Target

At least 300 items. A 20% split, chosen at labeling time and marked with
`is_locked_test_split: true`, is never shown to Katib during prompt/config
search (spec section 11). This split exists so a promotion decision is
never made against data the search process has effectively memorized.

## Format

One JSON object per line in `items.jsonl`, validated against
`schema.json`. Fields:

| Field | Type | Notes |
|---|---|---|
| `item_id` | string | Stable ID, referenced by review decisions and evaluation runs. |
| `source_url` | string | Where the item came from. Must be one of the permitted sources in `docs/DATA_SOURCES.md`. |
| `title` | string | |
| `body` | string | |
| `expected_sentiment` | string or null | `positive` / `negative` / `neutral`. |
| `expected_isin` | string or null | The correct primary entity, as an ISIN. `null` if the item is deliberately an unresolvable-entity test case. |
| `expected_event_type` | string or null | See the taxonomy draft in `prompts/s3_extraction/v0.1.0.md`; update both together if the taxonomy changes. |
| `expected_amounts` | array | Structured amounts expected from extraction. |
| `materiality_flag` | boolean or null | |
| `expected_propagation_targets` | array or null | ISINs expected to appear in impact propagation results for this item, used for precision@10 evaluation. Only populated for the subset of items chosen to test `docs/GRAPH_MODEL.md` section 6.3; `null` elsewhere, not an empty array, so it's clear which items were meant to test propagation at all. |
| `is_locked_test_split` | boolean | |
| `labeler` | string | Who labeled this item. |
| `labeled_ts` | string (ISO 8601) | |

## Current status

No items labeled yet (`items.jsonl` does not exist). Labeling tooling and
the first labeling pass are Phase 2 work. This README and `schema.json`
exist ahead of that so the format is settled before labeling starts,
rather than changing shape partway through a labeling pass.
