"""check_and_record must give a redelivered message the same answer it
got the first time. Uses fakeredis, so no Redis server is needed."""

import fakeredis

from services.dedup.simhash import simhash
from services.streaming.redis_dedup import check_and_record

ORIGINAL = "Reliance Industries board approves quarterly results for the period ended September"
NEAR_DUP = "Reliance Industries board approves quarterly results for the period ended September."


def test_new_document_is_kept_and_stays_kept_on_redelivery():
    r = fakeredis.FakeRedis(decode_responses=True)
    assert check_and_record(r, "h1", simhash(ORIGINAL)) is None
    # Redelivery: returns its own hash, which the consumer treats as "keep".
    assert check_and_record(r, "h1", simhash(ORIGINAL)) == "h1"


def test_near_duplicate_stays_dropped_on_redelivery():
    r = fakeredis.FakeRedis(decode_responses=True)
    check_and_record(r, "h1", simhash(ORIGINAL))
    assert check_and_record(r, "h2", simhash(NEAR_DUP)) == "h1"
    # Before the fix this returned "h2" and the near-duplicate got through.
    assert check_and_record(r, "h2", simhash(NEAR_DUP)) == "h1"
