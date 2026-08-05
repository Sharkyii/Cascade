# Prompts

Prompts are versioned artifacts in this system, since nothing here trains a
model. A prompt change is the equivalent of a model change elsewhere:
tracked, evaluated by P2 before promotion, and never inlined into
application code.

## Layout

```
prompts/
  s2_verifier/
    v0.1.0.md
  s3_extraction/
    v0.1.0.md
```

One directory per stage that uses a prompt (S2 verification, S3
extraction; S1 is FinBERT and has no prompt). Each file is one version,
named by semver. Serving config references a version by this filename, not
by inlined text; see `docs/EVALUATION.md` for how a version gets promoted.

## Versioning

- Patch (`v0.1.1`): wording changes that don't change the expected output
  shape or the task being asked.
- Minor (`v0.2.0`): changes to the task itself (new field extracted, new
  event type handled) that are still backward compatible with existing
  consumers of the output.
- Major (`v1.0.0`): first version considered stable enough to serve as the
  default, after passing P2 evaluation.

Every version bump triggers a P2 evaluation run against the golden set
before it can be promoted to serving config. A version that hasn't passed
P2 is a draft and should be labeled as such in its own file.

## Current state

The two files in this directory are first-draft prompts, written before
any model has been run against the golden set (that's Phase 3). Treat them
as a starting point for the offline cascade run in Phase 3, not as
validated prompts. Once Phase 3 produces baseline metrics, this README
gets updated with which version is actually in use and its measured
scores from `docs/EVALUATION.md`.
