"""Production Redis wiring for the `dd:*` prefix (dedup memory).

The near-duplicate decision logic is services/dedup/minhash.py (pure, unit
tested). This module only stores and looks up what that logic needs.

Key shapes (all expire after 30 days):
    dd:seen:{content_hash}         -> "1", or "dup:{other_hash}" once this item is
                                      found to be a near-duplicate of another
                                      (SET NX: the cheap exact-repeat check, and
                                      the stored decision a redelivery gets back)
    dd:mh:band:{i}:{band_key}      -> set of content_hashes sharing MinHash band i
    dd:mh:sig:{content_hash}       -> the item's MinHash signature (hex), for the
                                      full similarity check on band candidates

The older SimHash keys (dd:band:*, dd:fp:*) are no longer written and
expire on their own. During that window an item is only compared with
items indexed under MinHash; exact repeats are still caught by dd:seen,
and by Postgres ON CONFLICT downstream.

Order matters for speed: the exact-repeat check runs first, and the
MinHash signature is computed only for an item that is actually new. A
re-fetched or redelivered item costs one Redis call and no hashing.

Redis being down must degrade the system, not stop it: functions here let
redis.RedisError propagate, and dedup_consumer.py decides to degrade
("not a duplicate, process anyway") rather than crash.
"""

from __future__ import annotations

import os
from typing import Callable

import redis

from services.dedup.minhash import band_keys, decode, encode, similarity, THRESHOLD

DEDUP_TTL_SECONDS = 60 * 60 * 24 * 30  # 30 days, per docs/ARCHITECTURE.md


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
    """Exact-repeat check. True the first time a content_hash is seen (a
    real SET NX, not a get-then-set race)."""
    return bool(client.set(f"dd:seen:{content_hash}", "1", nx=True, ex=DEDUP_TTL_SECONDS))


def store_signature(client: redis.Redis, content_hash: str, sig: list[int]) -> None:
    pipe = client.pipeline()
    pipe.set(f"dd:mh:sig:{content_hash}", encode(sig), ex=DEDUP_TTL_SECONDS)
    for i, key in enumerate(band_keys(sig)):
        band = f"dd:mh:band:{i}:{key}"
        pipe.sadd(band, content_hash)
        pipe.expire(band, DEDUP_TTL_SECONDS)
    pipe.execute()


def find_near_duplicate(
    client: redis.Redis, content_hash: str, sig: list[int], threshold: float = THRESHOLD
) -> str | None:
    """Collect candidates that share at least one band, then run the full
    similarity check on those only. Returns the content_hash of the most
    similar near-duplicate, or None."""
    pipe = client.pipeline()
    for i, key in enumerate(band_keys(sig)):
        pipe.smembers(f"dd:mh:band:{i}:{key}")
    candidates: set[str] = set().union(*pipe.execute())
    candidates.discard(content_hash)
    if not candidates:
        return None

    ordered = sorted(candidates)
    stored = client.mget([f"dd:mh:sig:{c}" for c in ordered])
    best, best_score = None, threshold
    for candidate, encoded in zip(ordered, stored):
        if encoded is None:
            continue
        score = similarity(sig, decode(encoded))
        if score >= best_score:
            best, best_score = candidate, score
    return best


def check_and_record(
    client: redis.Redis, content_hash: str, compute_signature: Callable[[], list[int]]
) -> str | None:
    """The full dedup decision. Returns the content_hash this item
    duplicates, or None if it's new.

    A content_hash seen before returns its stored decision: itself (it was
    kept) or the hash it was a near-duplicate of (it was dropped), without
    computing a signature. A new item's signature is computed, checked
    against band candidates, and stored for future comparisons.
    """
    seen_key = f"dd:seen:{content_hash}"
    if not mark_seen_if_new(client, content_hash):
        previous = client.get(seen_key)
        if previous and previous.startswith("dup:"):
            return previous[len("dup:"):]
        return content_hash  # exact repeat of an item that was kept

    sig = compute_signature()
    if not sig:  # no words to compare
        return None
    duplicate_of = find_near_duplicate(client, content_hash, sig)
    if duplicate_of is not None:
        client.set(seen_key, f"dup:{duplicate_of}", ex=DEDUP_TTL_SECONDS)
    store_signature(client, content_hash, sig)
    return duplicate_of
