"""Postgres sink unit tests, no database needed. The replay test against
a real Postgres is in the README / RUNBOOK verification steps."""

from datetime import datetime, timezone

import pytest

from services.streaming.postgres_sink import INSERT_SQL, to_row

RECORD = {
    "primary_isin": "INE002A01018",
    "cluster_id": "abc",
    "content_hash": "abc",
    "mentioned_isins": ["INE002A01018"],
    "entity_confidence": 0.95,
    "resolution_method": "graph_fulltext",
    "title": "t",
    "body": "b",
    "published_ts": datetime(2026, 12, 1, tzinfo=timezone.utc),
    "ingested_ts": 1764547200000,  # epoch millis is accepted too
    "event_ts": None,
}


def test_insert_is_idempotent_on_content_hash():
    assert "ON CONFLICT (content_hash) DO NOTHING" in INSERT_SQL


def test_to_row_maps_fields_and_timestamps():
    row = to_row(RECORD)
    assert row["content_hash"] == "abc"
    assert row["ingested_ts"] == datetime(2025, 12, 1, tzinfo=timezone.utc)
    assert row["event_ts"] is None


def test_missing_field_raises_key_error_so_it_goes_to_dlq():
    bad = dict(RECORD)
    del bad["title"]
    with pytest.raises(KeyError):
        to_row(bad)
