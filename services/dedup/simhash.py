"""SimHash fingerprints, and the tokenizer shared with minhash.py.

The dedup *decision* is made with MinHash (services/dedup/minhash.py),
which measured far more accurate on short, formulaic filings. SimHash is
still computed for kept items because news.deduped.v1 carries a required
`simhash` field (schemas/avro/news_deduped_v1.avsc); dropping it would be
a breaking schema change. The Cloudflare deployment's TypeScript port
(cloudflare/src/dedup/simhash.ts) still uses SimHash for its decisions.

Pure functions only: no Redis, so everything here is unit tested alone.
"""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from functools import lru_cache

import numpy as np

HASH_BITS = 64
DEFAULT_NUM_BANDS = 4

_TOKEN_RE = re.compile(r"[a-z0-9]+")


def tokenize(text: str) -> list[str]:
    """Lowercase and split on non-alphanumeric characters.

    No stemming. Financial text is full of tickers, ISINs, and figures where
    stemming would collapse meaningfully different tokens together.
    """
    return _TOKEN_RE.findall(text.lower())


@lru_cache(maxsize=200_000)  # financial vocabulary repeats a lot; hashing is the slow part
def _token_hash(token: str) -> int:
    digest = hashlib.blake2b(token.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big")


def simhash(text: str, hashbits: int = HASH_BITS) -> int:
    """Compute a 64-bit SimHash fingerprint of `text`.

    Each token casts one +1/-1 vote per bit of its own hash; a fingerprint
    bit is set where the vote total is positive. Implemented with numpy:
    distinct tokens are counted once and weighted by frequency, and all 64
    bit columns are summed at once instead of looping bit by bit in Python.
    Same output as the original loop (test_simhash.py checks this), about
    17x faster on an 800-word filing (3.7 ms -> 0.2 ms).
    """
    if hashbits != HASH_BITS:
        raise ValueError("only 64-bit fingerprints are supported")
    counts = Counter(tokenize(text))
    if not counts:
        return 0

    hashes = np.fromiter((_token_hash(t) for t in counts), dtype="<u8", count=len(counts))  # little-endian, so bit order is fixed
    weights = np.fromiter(counts.values(), dtype=np.int64, count=len(counts))
    # (n_tokens, 64) matrix of bits; column i holds bit i of each token hash.
    bits = np.unpackbits(hashes.view(np.uint8).reshape(-1, 8), axis=1, bitorder="little")
    ones = weights @ bits  # weighted number of tokens with bit i set
    set_bits = 2 * ones > weights.sum()  # vote total > 0
    return int(np.packbits(set_bits, bitorder="little").view("<u8")[0])


def hamming_distance(a: int, b: int) -> int:
    return bin(a ^ b).count("1")


def band_values(
    fingerprint: int,
    num_bands: int = DEFAULT_NUM_BANDS,
    hashbits: int = HASH_BITS,
) -> list[int]:
    """Split a fingerprint into `num_bands` equal-width bands, band 0 holding
    the least significant bits. Each returned value is the suffix used in
    the Redis key `dd:band:{i}:{value}` for that band.
    """
    if hashbits % num_bands != 0:
        raise ValueError(f"{hashbits} bits does not split evenly into {num_bands} bands")
    band_bits = hashbits // num_bands
    mask = (1 << band_bits) - 1
    return [(fingerprint >> (band_bits * i)) & mask for i in range(num_bands)]


def to_signed_64(fingerprint: int) -> int:
    """SimHash fingerprints are unsigned 64-bit values, but Avro's `long`
    (used for the `simhash` field in schemas/avro/news_deduped_v1.avsc) is
    signed 64-bit two's complement. Reinterpret the top-bit-set half of
    the unsigned range as negative, same convention Java's `long` and most
    other 64-bit-hash-as-long serializations use. Found the hard way: an
    unconverted fingerprint with the top bit set overflows fastavro's
    schemaless_writer with "Python int too large to convert to C long."
    """
    return fingerprint if fingerprint < (1 << 63) else fingerprint - (1 << 64)


def from_signed_64(signed: int) -> int:
    """Inverse of to_signed_64: recovers the original unsigned 64-bit
    fingerprint from the signed value Avro deserializes."""
    return signed if signed >= 0 else signed + (1 << 64)


def is_duplicate(a: int, b: int, threshold: int = 3) -> bool:
    """Two fingerprints are duplicates if their Hamming distance is at or
    below `threshold` bits out of 64.

    3 is a conservative starting point, not a tuned value. Spec section 8.1
    calls for tuning this threshold against real fetched data and reporting
    the resulting dedup ratio in docs/EVALUATION.md; that pass hasn't run
    yet, so treat this default as provisional.
    """
    return hamming_distance(a, b) <= threshold
