"""check_and_record: the exact-repeat check comes first, a signature is
computed only for new items, and a redelivered message gets the same
answer it got the first time. Uses fakeredis, so no Redis is needed."""

import fakeredis
import pytest

from services.dedup.minhash import signature
from services.streaming.redis_dedup import check_and_record

ORIGINAL = (
    "Reliance Industries Limited has informed the exchange that a meeting of the board of "
    "directors will be held on January 16, 2027 to consider and approve the unaudited "
    "financial results for the quarter ended December 31, 2026."
)
NEAR_DUP = ORIGINAL.replace("consider and approve", "consider and adopt")
UNRELATED = "SEBI has proposed new disclosure norms for related-party transactions involving listed companies."


def sig_of(text):
    return lambda: signature(text)


def must_not_be_called():
    pytest.fail("signature computed for an item that was already seen")


@pytest.fixture
def r():
    return fakeredis.FakeRedis(decode_responses=True)


def test_new_item_is_kept_and_stays_kept_on_redelivery(r):
    assert check_and_record(r, "h1", sig_of(ORIGINAL)) is None
    # Redelivery: answered from dd:seen, no signature computed.
    assert check_and_record(r, "h1", must_not_be_called) == "h1"


def test_near_duplicate_is_dropped_and_stays_dropped_on_redelivery(r):
    check_and_record(r, "h1", sig_of(ORIGINAL))
    assert check_and_record(r, "h2", sig_of(NEAR_DUP)) == "h1"
    assert check_and_record(r, "h2", must_not_be_called) == "h1"


def test_unrelated_item_is_kept(r):
    check_and_record(r, "h1", sig_of(ORIGINAL))
    assert check_and_record(r, "h3", sig_of(UNRELATED)) is None


def test_item_with_no_words_is_kept_and_not_indexed(r):
    assert check_and_record(r, "h4", sig_of("")) is None
    assert not list(r.scan_iter("dd:mh:*"))
