"""Shared connector logic: RSS parsing and Avro production through Schema
Registry, reused by every connector in this package (spec section 3/4).

Not a general XML parser: a targeted extractor for the <item> shape RSS
feeds actually use. Confirmed against two real, structurally different
feeds while building this -- BSE's has no <description> (only
title/link/author/pubDate/guid), SEBI's does -- so every field lookup
here is optional and a missing one becomes an empty string, not a crash.
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
from dataclasses import dataclass
from pathlib import Path

import requests
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

logger = logging.getLogger("connectors")

_REPO_ROOT = Path(__file__).resolve().parent.parent
_ITEM_RE = re.compile(r"<item\b[^>]*>(.*?)</item>", re.IGNORECASE | re.DOTALL)
_CDATA_RE = re.compile(r"^<!\[CDATA\[(.*)\]\]>$", re.DOTALL)


@dataclass(frozen=True)
class FeedItem:
    title: str
    link: str
    pub_date: str | None
    description: str


def _extract_field(block: str, tag: str) -> str | None:
    match = re.search(rf"<{tag}\b[^>]*>(.*?)</{tag}>", block, re.IGNORECASE | re.DOTALL)
    if not match:
        return None
    raw = match.group(1).strip()
    cdata = _CDATA_RE.match(raw)
    return (cdata.group(1) if cdata else raw).strip()


def parse_rss_items(xml_text: str) -> list[FeedItem]:
    items = []
    for match in _ITEM_RE.finditer(xml_text):
        block = match.group(1)
        items.append(
            FeedItem(
                title=_extract_field(block, "title") or "",
                link=_extract_field(block, "link") or "",
                pub_date=_extract_field(block, "pubDate"),
                description=_extract_field(block, "description") or "",
            )
        )
    return items


def content_hash(title: str, url: str) -> str:
    return hashlib.sha256(f"{title}\n{url}".encode("utf-8")).hexdigest()


def parse_pub_date_ms(pub_date: str | None, fallback_ms: int) -> int:
    if not pub_date:
        return fallback_ms
    for fmt in ("%a, %d %b %Y %H:%M:%S %Z", "%d %b, %Y %z", "%d %b %Y %z"):
        try:
            return int(time.mktime(time.strptime(pub_date, fmt)) * 1000)
        except ValueError:
            continue
    logger.warning("could not parse pubDate %r, using fetch time", pub_date)
    return fallback_ms


def fetch_feed(url: str, timeout: float = 15.0) -> list[FeedItem]:
    response = requests.get(url, timeout=timeout, headers={"User-Agent": "cascade-connector/0.1"})
    response.raise_for_status()
    return parse_rss_items(response.text)


class NewsRawProducer:
    """Produces real Avro-encoded messages onto news.raw.v1 (or another
    topic sharing the same schema), through the running Schema Registry --
    same pattern already proven in pipelines/p1_backfill.py.
    """

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        schema_registry_url: str = "http://localhost:8081",
        schema_path: str = str(_REPO_ROOT / "schemas" / "avro" / "news_raw_v1.avsc"),
        topic: str = "news.raw.v1",
    ) -> None:
        self.topic = topic
        with open(schema_path, encoding="utf-8") as f:
            schema_json = f.read()
        registry = SchemaRegistryClient({"url": schema_registry_url})
        self._serializer = AvroSerializer(registry, schema_json)
        self._producer = Producer({"bootstrap.servers": bootstrap_servers})
        self._errors: list[str] = []
        self._produced = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self._errors.append(str(err))
        else:
            self._produced += 1

    def produce(self, record: dict, key: str | None = None) -> None:
        """`key` defaults to record["source_id"] (the NewsRaw shape); pass
        it explicitly for other schemas, e.g. SocialRaw's post_id."""
        value = self._serializer(record, SerializationContext(self.topic, MessageField.VALUE))
        self._producer.produce(
            topic=self.topic,
            key=key if key is not None else record["source_id"],
            value=value,
            on_delivery=self._on_delivery,
        )

    def flush(self, timeout: float = 30.0) -> int:
        self._producer.flush(timeout)
        if self._errors:
            raise RuntimeError(f"{len(self._errors)} record(s) failed to produce: {self._errors}")
        return self._produced


def build_news_raw_record(
    source_id: str,
    source: str,
    item: FeedItem,
    ingested_ts_ms: int,
) -> dict:
    return {
        "source_id": source_id,
        "content_hash": content_hash(item.title, item.link),
        "source": source,
        "url": item.link,
        "title": item.title,
        "body": item.description,
        "raw_object_uri": None,
        "etag": None,
        "published_ts": parse_pub_date_ms(item.pub_date, ingested_ts_ms),
        "ingested_ts": ingested_ts_ms,
        "event_ts": None,
    }
