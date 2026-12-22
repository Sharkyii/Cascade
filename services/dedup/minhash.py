"""MinHash near-duplicate detection: the dedup decision.

Pure functions only (no Redis): turning a text into a MinHash signature,
estimating how similar two signatures are, and cutting a signature into
LSH bands for candidate lookup. services/streaming/redis_dedup.py stores
and looks these up.

How it works:
  1. The text is split into overlapping 3-word phrases ("shingles").
  2. MinHash (128 hash functions, via the Rust library rensa) summarises
     that set of phrases as 128 numbers. For two texts, the share of
     positions where their numbers match estimates the Jaccard similarity
     of their phrase sets: shared phrases / all phrases.
  3. Two texts with similarity >= 0.7 are near-duplicates.
  4. To avoid comparing against every past article, the 128 numbers are
     cut into 32 bands of 4. Articles sharing any whole band become
     candidates (LSH); only candidates get the full comparison. With 32 x 4
     bands, a pair at similarity 0.7 becomes a candidate >99.9% of the time.

Why MinHash and not SimHash (measured 2026-12-22, see docs/ARCHITECTURE.md):
SimHash at <= 3 bits caught only 40% of 40-word notices with one word
changed; loosening it wrongly matched different real SEBI notices, which
are formulaic. MinHash at 0.7 caught 100% of one-word edits with no false
matches on that day's live BSE/SEBI feed, and is ~30x faster to compute.
"""

from __future__ import annotations

import hashlib
from array import array

from rensa import RMinHash

from services.dedup.simhash import tokenize

NUM_PERM = 128
SEED = 42  # fixed: signatures are stored and compared across processes and restarts
SHINGLE_WORDS = 3
NUM_BANDS = 32
ROWS_PER_BAND = NUM_PERM // NUM_BANDS
THRESHOLD = 0.7


def shingles(text: str, k: int = SHINGLE_WORDS) -> list[str]:
    """Overlapping k-word phrases. A text shorter than k words is one shingle."""
    tokens = tokenize(text)
    if len(tokens) <= k:
        return [" ".join(tokens)] if tokens else []
    return [" ".join(tokens[i : i + k]) for i in range(len(tokens) - k + 1)]


def signature(text: str) -> list[int]:
    """128 unsigned 32-bit values. Empty for text with no words, which is
    never treated as a near-duplicate of anything."""
    phrases = shingles(text)
    if not phrases:
        return []
    m = RMinHash(num_perm=NUM_PERM, seed=SEED)
    m.update(phrases)
    return list(m.digest())


def similarity(a: list[int], b: list[int]) -> float:
    """Estimated Jaccard similarity: the share of positions that match."""
    if not a or len(a) != len(b):
        return 0.0
    return sum(x == y for x, y in zip(a, b)) / len(a)


def is_near_duplicate(a: list[int], b: list[int], threshold: float = THRESHOLD) -> bool:
    return similarity(a, b) >= threshold


def band_keys(sig: list[int]) -> list[str]:
    """One short hash per band of ROWS_PER_BAND values. Two signatures that
    share a band key agree on all 4 values in that band."""
    return [
        hashlib.blake2b(array("I", sig[i * ROWS_PER_BAND : (i + 1) * ROWS_PER_BAND]).tobytes(), digest_size=8).hexdigest()
        for i in range(NUM_BANDS)
    ]


def encode(sig: list[int]) -> str:
    """Compact text form for storing in Redis (1,024 hex characters)."""
    return array("I", sig).tobytes().hex()


def decode(text: str) -> list[int]:
    return list(array("I", bytes.fromhex(text)))
