"""Entity resolution: turning a mention of a company name into an ISIN.

The resolution chain is cache -> graph fulltext -> fuzzy match ->
unresolved, per spec section 8.2. The chain itself is pure and unit tested
here with fake lookups; the real Redis and Neo4j clients get wired in at
the edges in Phase 4. This module never imports either.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import Callable, Optional

_WHITESPACE_RE = re.compile(r"\s+")
_SUFFIX_RE = re.compile(
    r"\b(ltd|limited|pvt|private|inc|incorporated|corp|corporation|plc|llp|co)\b\.?",
    re.IGNORECASE,
)
_PUNCTUATION_RE = re.compile(r"[^\w\s&]")


def normalize_name(name: str) -> str:
    """Lowercase, drop common corporate suffixes, collapse whitespace.

    "Reliance Industries Ltd." and "reliance industries" need to normalize
    to the same string, or the alias cache never hits and every mention
    falls through to the more expensive lookups.
    """
    name = name.lower()
    name = _SUFFIX_RE.sub("", name)
    name = _PUNCTUATION_RE.sub(" ", name)
    return _WHITESPACE_RE.sub(" ", name).strip()


@dataclass(frozen=True)
class ResolutionResult:
    isin: Optional[str]
    confidence: float
    method: str  # cache | graph_fulltext | fuzzy_match | unresolved


CandidateLookup = Callable[[str], Optional[str]]
FuzzyCandidatesLookup = Callable[[str], list[tuple[str, str]]]


def fuzzy_score(a: str, b: str) -> float:
    return SequenceMatcher(None, normalize_name(a), normalize_name(b)).ratio()


def resolve(
    raw_name: str,
    cache_lookup: CandidateLookup,
    graph_fulltext_lookup: CandidateLookup,
    fuzzy_candidates_lookup: FuzzyCandidatesLookup,
    fuzzy_threshold: float = 0.85,
) -> ResolutionResult:
    """Resolve a raw entity mention to an ISIN.

    `cache_lookup` and `graph_fulltext_lookup` each take a normalized name
    and return an ISIN or None. `fuzzy_candidates_lookup` takes a normalized
    name and returns a list of (candidate_name, isin) pairs to score against
    -- in production this is a Neo4j fulltext query widened to return several
    near matches instead of the top one.

    entity_confidence (the `confidence` field on the result) is reported
    separately from event confidence, per spec section 8.2. Unresolved
    entities must never auto-publish; that gate is the caller's
    responsibility, enforced where events are written to news.events.v1.
    """
    normalized = normalize_name(raw_name)
    if not normalized:
        return ResolutionResult(isin=None, confidence=0.0, method="unresolved")

    cached = cache_lookup(normalized)
    if cached is not None:
        return ResolutionResult(isin=cached, confidence=1.0, method="cache")

    graph_hit = graph_fulltext_lookup(normalized)
    if graph_hit is not None:
        return ResolutionResult(isin=graph_hit, confidence=0.95, method="graph_fulltext")

    best_isin: Optional[str] = None
    best_score = 0.0
    for candidate_name, isin in fuzzy_candidates_lookup(normalized):
        score = fuzzy_score(normalized, candidate_name)
        if score > best_score:
            best_isin, best_score = isin, score

    if best_isin is not None and best_score >= fuzzy_threshold:
        return ResolutionResult(isin=best_isin, confidence=best_score, method="fuzzy_match")

    return ResolutionResult(isin=None, confidence=0.0, method="unresolved")
