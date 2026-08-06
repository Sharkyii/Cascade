"""Production Redis wiring for the `ent:*` prefix (spec section 5.2,
docs/ARCHITECTURE.md section 5.2): the read-through alias cache in front
of Neo4j entity resolution.

Provides `cache_lookup`, matching the `CandidateLookup` shape
services/entity_resolution/resolver.py's `resolve()` expects as its first
lookup in the chain.
"""

from __future__ import annotations

import redis

ALIAS_TTL_SECONDS = 60 * 60 * 24  # 24h, per docs/ARCHITECTURE.md section 5.2


def get_alias_isin(client: redis.Redis, normalized_name: str) -> str | None:
    return client.get(f"ent:alias:{normalized_name}")


def set_alias_isin(client: redis.Redis, normalized_name: str, isin: str) -> None:
    client.set(f"ent:alias:{normalized_name}", isin, ex=ALIAS_TTL_SECONDS)


def make_cache_lookup(client: redis.Redis):
    """Returns a CandidateLookup closure over `client`, for passing
    directly into resolver.resolve()."""

    def _lookup(normalized_name: str) -> str | None:
        return get_alias_isin(client, normalized_name)

    return _lookup
