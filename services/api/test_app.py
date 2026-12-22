"""API unit tests with an in-memory store, no Postgres needed. The fake
applies the same keyset rule the SQL does, so these check the paging
logic (limit + 1, cursor round trip, no gaps or repeats) and validation."""

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from services.api.app import create_app, decode_cursor, encode_cursor

T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
RELIANCE = "INE002A01018"
TCS = "INE467B01029"


def make_row(i, isin, ts):
    return {
        "content_hash": f"h{i:03d}",
        "cluster_id": f"h{i:03d}",
        "primary_isin": isin,
        "mentioned_isins": [isin] if isin != "UNRESOLVED" else [],
        "entity_confidence": 0.95,
        "resolution_method": "graph_fulltext",
        "title": f"title {i}",
        "body": "body",
        "published_ts": ts,
        "ingested_ts": ts,
        "event_ts": None,
    }


class FakeStore:
    def __init__(self, rows, healthy=True):
        self.rows = rows
        self.healthy = healthy

    def ping(self):
        if not self.healthy:
            raise ConnectionError("connection refused")

    def query(self, _sql, params):
        if "isin" in params:
            rows = [r for r in self.rows if r["primary_isin"] == params["isin"]]
        else:
            rows = [r for r in self.rows if r["primary_isin"] != "UNRESOLVED"]
        if "ts" in params:
            ts, h = params["ts"], params["hash"]
            rows = [r for r in rows if r["published_ts"] < ts or (r["published_ts"] == ts and r["content_hash"] > h)]
        rows.sort(key=lambda r: r["content_hash"])
        rows.sort(key=lambda r: r["published_ts"], reverse=True)
        return rows[: params["limit"]]


@pytest.fixture
def rows():
    out = []
    for i in range(25):
        # pairs of rows share a timestamp, to exercise the content_hash tie-break
        out.append(make_row(i, RELIANCE, T0 - timedelta(minutes=i // 2)))
    out.append(make_row(100, TCS, T0))
    out.append(make_row(101, "UNRESOLVED", T0))
    return out


def client_for(store):
    return TestClient(create_app(store))


def test_pages_through_a_company_without_gaps_or_repeats(rows):
    with client_for(FakeStore(rows)) as c:
        seen, cursor, pages = [], None, 0
        while True:
            params = {"limit": 10, **({"cursor": cursor} if cursor else {})}
            body = c.get(f"/companies/{RELIANCE}/news", params=params).json()
            seen += [i["content_hash"] for i in body["items"]]
            pages += 1
            cursor = body["next_cursor"]
            if cursor is None:
                break
    assert pages == 3
    assert len(seen) == 25 and len(set(seen)) == 25


def test_news_excludes_unresolved(rows):
    with client_for(FakeStore(rows)) as c:
        body = c.get("/news", params={"limit": 100}).json()
    isins = {i["primary_isin"] for i in body["items"]}
    assert isins == {RELIANCE, TCS}
    assert body["next_cursor"] is None


def test_rejects_bad_isin_and_bad_cursor(rows):
    with client_for(FakeStore(rows)) as c:
        assert c.get("/companies/UNRESOLVED/news").status_code == 422
        assert c.get(f"/companies/{RELIANCE}/news", params={"cursor": "not-a-cursor"}).status_code == 400
        assert c.get("/news", params={"limit": 0}).status_code == 422


def test_health(rows):
    with client_for(FakeStore(rows)) as c:
        assert c.get("/health").json() == {"status": "ok", "postgres": "ok"}
    with client_for(FakeStore(rows, healthy=False)) as c:
        assert c.get("/health").status_code == 503


def test_cursor_round_trip():
    ts = datetime(2026, 12, 1, 10, 30, 0, 123456, tzinfo=timezone.utc)
    assert decode_cursor(encode_cursor(ts, "abc")) == (ts, "abc")
