# Cost

This document tracks GPU utilization, cost per 1000 articles processed, and
the measured savings from the three levers built into the design
specifically to control cost: the S1-to-S2 confidence skip (tau), KServe
scale-to-zero on the LLM endpoint, and the Redis inference result cache.

## Status

No cost numbers exist yet. This document is a placeholder until KServe is
deployed (Phase 6) and the pipeline has run against real or golden-set
traffic long enough to measure GPU time and cache behavior. It's kept in
the repository from the start, rather than added later, so that whoever
builds each cost-relevant piece knows a number is expected of them and
isn't the one deciding what "acceptable cost" means after the fact.

## What will be measured here

**Model cascade cost**

- GPU utilization for the vLLM-served Qwen2.5-7B endpoint (S2 and S3 share
  one served model; there is exactly one GPU footprint to account for, not
  two).
- Cold-start latency on scale-to-zero, and how often a cold start is
  actually hit given real traffic patterns.
- Request batching throughput at batch sizes 1, 8, 32, and 64, and the
  batch size distribution actually observed in production traffic.
- Fraction of documents where S1's confidence exceeds tau and S2 is
  skipped entirely (the "cost path" in the InferenceGraph), and the dollar
  savings that represents.

**Cache cost**

- Redis inference cache (`inf:*`) hit rate. Expected to be high, since
  duplicate stories, backfills, and re-runs are common in this domain; this
  is meant to be a headline number once it's measured, not a footnote.
- Because the model version and prompt version are both part of the cache
  key (`inf:{model_version}:{prompt_version}:{content_hash}`), a prompt
  change cannot silently serve stale cached results and does not require a
  manual cache bust on promotion. Worth re-verifying this holds once the
  promotion gate (Phase 8) actually ships a new prompt version live.

**End-to-end**

- Cost per 1000 articles, broken down by pipeline stage, so it's clear
  whether GPU time, cache misses, or something else dominates.

## How this gets filled in

Each number above gets added once the corresponding phase in the build
order has run and produced it, with the date it was measured and the
traffic conditions (golden-set replay vs. live volume) it was measured
under. A projected or estimated number does not belong in this document;
if a number isn't measured yet, the row stays marked "not yet measured"
rather than filled with a guess.
