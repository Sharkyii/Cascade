"""SimHash-based near-duplicate detection.

Pure functions only: computing a SimHash fingerprint, splitting it into LSH
bands, and comparing two fingerprints by Hamming distance. This is the core
of the dedup processor described in the spec (section 8.1) and in
docs/ARCHITECTURE.md section 5.1.

The Redis-backed index (`dd:band:{i}:{value}` lookups, the seen-set, the
Bloom filter pre-check) is Phase 4 work and is deliberately not in this
file, so the clustering logic can be tested without Redis running.
"""

from __future__ import annotations

import hashlib
import re

HASH_BITS = 64
DEFAULT_NUM_BANDS = 4

_TOKEN_RE = re.compile(r"[a-z0-9]+")


def tokenize(text: str) -> list[str]:
    """Lowercase and split on non-alphanumeric characters.

    No stemming. Financial text is full of tickers, ISINs, and figures where
    stemming would collapse meaningfully different tokens together.
    """
    return _TOKEN_RE.findall(text.lower())


def _token_hash(token: str) -> int:
    digest = hashlib.blake2b(token.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big")


def simhash(text: str, hashbits: int = HASH_BITS) -> int:
    """Compute a `hashbits`-bit SimHash fingerprint of `text`.

    Each distinct token casts one +1/-1 vote per bit of its own hash,
    weighted by how many times it appears; a fingerprint bit is set where
    the vote total is positive. Two documents that share most of their
    tokens end up with fingerprints a small Hamming distance apart, which
    is what makes banded LSH lookups against candidates work.
    """
    tokens = tokenize(text)
    if not tokens:
        return 0

    weights = [0] * hashbits
    for token in tokens:
        token_hash = _token_hash(token)
        for bit in range(hashbits):
            if (token_hash >> bit) & 1:
                weights[bit] += 1
            else:
                weights[bit] -= 1

    fingerprint = 0
    for bit in range(hashbits):
        if weights[bit] > 0:
            fingerprint |= 1 << bit
    return fingerprint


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
