"""Outage handling in entity_resolution_consumer.resolve_one: Neo4j or
Redis being down must degrade the result, never raise. No infra needed."""

import fakeredis
import neo4j.exceptions
import redis

from services.streaming import entity_resolution_consumer as erc

VALUE = {"content_hash": "h1", "title": "Reliance Industries results", "body": "Board meeting outcome"}
RELIANCE = "INE002A01018"


class DownDriver:
    """What the real driver does when Neo4j is stopped."""

    def session(self, **_kwargs):
        raise neo4j.exceptions.ServiceUnavailable("Couldn't connect to localhost:7687")


class DownRedis:
    def get(self, *_a, **_k):
        raise redis.ConnectionError("Connection refused")

    def set(self, *_a, **_k):
        raise redis.ConnectionError("Connection refused")


def test_neo4j_down_marks_unresolved_instead_of_crashing():
    result = erc.resolve_one(VALUE, fakeredis.FakeRedis(decode_responses=True), DownDriver())
    assert result.isin is None
    assert result.method == "unresolved"


def test_neo4j_dropping_after_mention_found_still_degrades(monkeypatch):
    def down(_name):
        raise neo4j.exceptions.SessionExpired("connection lost")

    monkeypatch.setattr(erc, "find_mention", lambda _d, _t: "Reliance Industries")
    monkeypatch.setattr(erc, "make_lookups", lambda _d: (down, down))
    result = erc.resolve_one(VALUE, fakeredis.FakeRedis(decode_responses=True), object())
    assert result.method == "unresolved"


def test_redis_down_falls_through_to_neo4j(monkeypatch):
    monkeypatch.setattr(erc, "find_mention", lambda _d, _t: "Reliance Industries")
    monkeypatch.setattr(erc, "make_lookups", lambda _d: (lambda _n: RELIANCE, lambda _n: []))
    result = erc.resolve_one(VALUE, DownRedis(), object())
    assert result.isin == RELIANCE
    assert result.method == "graph_fulltext"
