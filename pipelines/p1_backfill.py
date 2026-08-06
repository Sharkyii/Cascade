"""P1: Backfill (manual trigger, per spec section 9).

Historical ingestion, replayed into news.raw.v1. Produces sample records as
real Avro-encoded messages through Schema Registry, matching
schemas/avro/news_raw_v1.avsc -- not a JSON shortcut. AGENTS.md is explicit
that a component emitting JSON on a topic that should be Avro "is not
done," and that rule applies here too.

pipelines/sample_data/backfill_sample.jsonl holds clearly-labeled synthetic
fixture records (not real historical filings) with the fields a source
would actually provide; content_hash and ingested_ts are computed here at
module load time, the same way a real connector would compute them, rather
than being hardcoded in the fixture file.

Runnable locally via kfp.local against the Docker Compose Kafka + Schema
Registry. See pipelines/README.md.
"""

import hashlib
import json
import time
from pathlib import Path

from kfp import dsl

_REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SAMPLE_PATH = str(Path(__file__).resolve().parent / "sample_data" / "backfill_sample.jsonl")
SCHEMA_PATH = str(_REPO_ROOT / "schemas" / "avro" / "news_raw_v1.avsc")

with open(SCHEMA_PATH, encoding="utf-8") as f:
    _NEWS_RAW_SCHEMA_JSON = f.read()


def _content_hash(title: str, url: str) -> str:
    return hashlib.sha256(f"{title}\n{url}".encode("utf-8")).hexdigest()


def _load_default_records() -> list[dict]:
    records = []
    ingested_ts = int(time.time() * 1000)
    with open(DEFAULT_SAMPLE_PATH, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            record["content_hash"] = _content_hash(record["title"], record["url"])
            record.setdefault("raw_object_uri", None)
            record.setdefault("etag", None)
            record["ingested_ts"] = ingested_ts
            record["event_ts"] = None
            records.append(record)
    return records


_DEFAULT_RECORDS_JSON = json.dumps(_load_default_records())


@dsl.component(
    base_image="python:3.12-slim",
    packages_to_install=["confluent-kafka[avro]==2.5.0"],
)
def produce_backfill_records(
    records_json: str,
    schema_json: str,
    bootstrap_servers: str,
    schema_registry_url: str,
    topic: str = "news.raw.v1",
) -> int:
    import json as _json

    from confluent_kafka import Producer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    records = _json.loads(records_json)

    schema_registry = SchemaRegistryClient({"url": schema_registry_url})
    avro_serializer = AvroSerializer(schema_registry, schema_json)
    producer = Producer({"bootstrap.servers": bootstrap_servers})

    produced = 0
    errors: list[str] = []

    def _on_delivery(err, _msg):
        nonlocal produced
        if err is not None:
            errors.append(str(err))
        else:
            produced += 1

    for record in records:
        value = avro_serializer(record, SerializationContext(topic, MessageField.VALUE))
        producer.produce(topic=topic, key=record["source_id"], value=value, on_delivery=_on_delivery)

    producer.flush(30)

    if errors:
        raise RuntimeError(f"{len(errors)} record(s) failed to produce: {errors}")

    return produced


@dsl.pipeline(
    name="p1-backfill",
    description="Manual: historical ingestion, replayed into news.raw.v1 as real Avro messages via Schema Registry.",
)
def p1_backfill_pipeline(
    records_json: str = _DEFAULT_RECORDS_JSON,
    schema_json: str = _NEWS_RAW_SCHEMA_JSON,
    bootstrap_servers: str = "localhost:9092",
    schema_registry_url: str = "http://localhost:8081",
    topic: str = "news.raw.v1",
) -> None:
    produce_backfill_records(
        records_json=records_json,
        schema_json=schema_json,
        bootstrap_servers=bootstrap_servers,
        schema_registry_url=schema_registry_url,
        topic=topic,
    )
