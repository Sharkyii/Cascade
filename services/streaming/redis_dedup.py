"""Production Redis wiring for the `dd:*` prefix (spec section 5.1,
docs/ARCHITECTURE.md section 5.1).

This is the only new I/O in the dedup path: the actual near-duplicate
decision logic is entirely services/dedup/simhash.py, already unit tested
and untouched here. This module just gives that logic somewhere real to
read and write band membership.

Key shapes:
    dd:seen:{content_hash}       -> "1", or "dup:{other_hash}" once this document
                                   is found to be a near-duplicate of another
                                   (SETNX, exact-hash pre-check; the stored
                                   decision makes a redelivery get the same answer)
    dd:band:{band_index}:{value} -> Set of content_hash   (candidates sharing a band)
    dd:fp:{content_hash}         -> fingerprint (decimal string)  (for exact Hamming
                                   distance once band candidates are found)

Redis being down must degrade the system, not stop it (spec section 12):
every public function here lets a redis.RedisError propagate rather than
swallowing it, and services/streaming/dedup_consumer.py is the layer that
decides to degrade (treat as "not a duplicate, process anyway") rather
than crash. Keeping that decision at the consumer, not here, is
deliberate: a library function shouldn't quietly decide "how the caller
wants to fail."
"""

from __future__ import annotations

import os

import redis

from services.dedup.simhash import band_values, hamming_distance

DEDUP_TTL_SECONDS = 60 * 60 * 24 * 30  # 30 days, per docs/ARCHITECTURE.md section 5.1
NUM_BANDS = 4
SIMHASH_THRESHOLD = 3


def client_from_env() -> redis.Redis:
    return redis.Redis(
        host=os.environ.get("REDIS_HOST", "localhost"),
        port=int(os.environ.get("REDIS_PORT", "6380")),  # 6380: see docker-compose.yml comment on the redis service
        db=0,
        socket_timeout=2.0,
        socket_connect_timeout=2.0,
        decode_responses=True,
    )


def mark_seen_if_new(client: redis.Redis, content_hash: str) -> bool:
    """Exact-hash pre-check. Returns True if this is the first time we've
    seen this content_hash (a real SETNX, not a get-then-set race)."""
    return bool(client.set(f"dd:seen:{content_hash}", "1", nx=True, ex=DEDUP_TTL_SECONDS))


def store_fingerprint(client: redis.Redis, content_hash: str, fingerprint: int) -> None:
    pipe = client.pipeline()
    pipe.set(f"dd:fp:{content_hash}", str(fingerprint), ex=DEDUP_TTL_SECONDS)
    for band_index, band_value in enumerate(band_values(fingerprint, NUM_BANDS)):
        key = f"dd:band:{band_index}:{band_value}"
        pipe.sadd(key, content_hash)
        pipe.expire(key, DEDUP_TTL_SECONDS)
    pipe.execute()


def find_near_duplicate(
    client: redis.Redis,
    content_hash: str,
    fingerprint: int,
    threshold: int = SIMHASH_THRESHOLD,
) -> str | None:
    """Looks up band candidates and does exact Hamming distance on each,
    per spec section 5.1 ("Lookup gets candidates from all 4 bands, then
    exact Hamming distance on candidates only"). Returns the content_hash
    of the first near-duplicate found, or None.
    """
    candidates: set[str] = set()
    for band_index, band_value in enumerate(band_values(fingerprint, NUM_BANDS)):
        key = f"dd:band:{band_index}:{band_value}"
        candidates.update(client.smembers(key))
    candidates.discard(content_hash)

    if not candidates:
        return None

    fingerprint_strings = client.mget([f"dd:fp:{c}" for c in candidates])
    for candidate_hash, candidate_fp in zip(candidates, fingerprint_strings):
        if candidate_fp is None:
            continue
        if hamming_distance(fingerprint, int(candidate_fp)) <= threshold:
            return candidate_hash
    return None


def check_and_record(client: redis.Redis, content_hash: str, fingerprint: int) -> str | None:
    """The full dedup decision: exact-hash check, then near-duplicate
    check, then record this document's own fingerprint for future
    comparisons.

    Returns the content_hash of whatever this duplicates, or None if it's
    genuinely new. A content_hash seen before returns either itself (it
    was kept the first time) or the hash it was a near-duplicate of (it
    was dropped the first time). The stored decision makes a redelivered
    message get the same answer it got on its first pass.
    """
    seen_key = f"dd:seen:{content_hash}"
    if not mark_seen_if_new(client, content_hash):
        previous = client.get(seen_key)
        if previous and previous.startswith("dup:"):
            return previous[len("dup:"):]
        return content_hash  # exact repeat of a document that was kept

    duplicate_of = find_near_duplicate(client, content_hash, fingerprint)
    if duplicate_of is not None:
        client.set(seen_key, f"dup:{duplicate_of}", ex=DEDUP_TTL_SECONDS)
    store_fingerprint(client, content_hash, fingerprint)
    return duplicate_of
