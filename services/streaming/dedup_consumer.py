"""Kafka consumer: news.raw.v1 -> news.deduped.v1.

The dedup decision logic is entirely services/dedup/simhash.py (pure,
unit tested, untouched here). This file is the I/O shell: Kafka
consume/produce plus Redis-backed band/seen-set checks via
services/streaming/redis_dedup.py.

Manual offset commit after the downstream write succeeds (spec section
4.4): at-least-once delivery, made harmless by dd:seen:* idempotency.

Redis being down degrades rather than stops processing (spec section 12):
if a Redis call raises, this logs loudly and falls back to "not a
duplicate, process anyway" rather than blocking the partition.

Known simplification: this produces one deduped record per raw message,
with a single-member cluster (cluster_id == content_hash). Real cluster
formation (multiple source_urls merged under one cluster_id when a
near-duplicate is found) is follow-on work -- right now a detected
near-duplicate is simply dropped, not merged.

    python -m services.streaming.dedup_consumer
    python -m services.streaming.dedup_consumer --max-messages 50   # bounded run, for testing
"""

import argparse
import logging

import redis as redis_lib
from confluent_kafka.serialization import MessageField, SerializationContext

from services.dedup.simhash import simhash, to_signed_64
from services.streaming.kafka_io import make_avro_deserializer, make_avro_producer_pair, make_consumer, schema_path
from services.streaming.redis_dedup import check_and_record, client_from_env

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("dedup_consumer")

SOURCE_TOPIC = "news.raw.v1"
SINK_TOPIC = "news.deduped.v1"
GROUP_ID = "cascade-dedup-consumer"


def process_one(value: dict, redis_client: redis_lib.Redis, producer, serializer) -> bool:
    """Returns True if a deduped record was produced, False if this
    message was dropped as a duplicate."""
    text = f"{value['title']}\n{value['body']}"
    fingerprint = simhash(text)

    duplicate_of = None
    try:
        duplicate_of = check_and_record(redis_client, value["content_hash"], fingerprint)
    except redis_lib.RedisError as exc:
        logger.warning("Redis unavailable (%s); degrading to no-dedup for %s", exc, value["content_hash"])

    if duplicate_of is not None and duplicate_of != value["content_hash"]:
        logger.info("dropping duplicate %s (of %s)", value["content_hash"], duplicate_of)
        return False

    deduped_record = {
        "cluster_id": value["content_hash"],
        "content_hash": value["content_hash"],
        "member_content_hashes": [value["content_hash"]],
        "source_urls": [value["url"]],
        "simhash": to_signed_64(fingerprint),  # Avro's `long` is signed; see simhash.py's to_signed_64 docstring
        "title": value["title"],
        "body": value["body"],
        "published_ts": value["published_ts"],
        "ingested_ts": value["ingested_ts"],
        "event_ts": value.get("event_ts"),
    }
    out_bytes = serializer(deduped_record, SerializationContext(SINK_TOPIC, MessageField.VALUE))
    producer.produce(topic=SINK_TOPIC, key=deduped_record["cluster_id"], value=out_bytes)
    producer.flush(10)
    return True


def run(
    bootstrap_servers: str = "localhost:9092",
    schema_registry_url: str = "http://localhost:8081",
    max_messages: int | None = None,
    poll_timeout: float = 2.0,
) -> int:
    consumer = make_consumer(GROUP_ID, bootstrap_servers)
    consumer.subscribe([SOURCE_TOPIC])

    deserializer = make_avro_deserializer(schema_registry_url, schema_path("news_raw_v1.avsc"))
    producer, serializer = make_avro_producer_pair(
        schema_registry_url, schema_path("news_deduped_v1.avsc"), bootstrap_servers
    )
    redis_client = client_from_env()

    processed = 0
    produced = 0
    empty_polls = 0
    try:
        while max_messages is None or processed < max_messages:
            msg = consumer.poll(poll_timeout)
            if msg is None:
                empty_polls += 1
                if max_messages is not None and empty_polls >= 2:
                    break
                continue
            if msg.error():
                logger.error("consumer error: %s", msg.error())
                continue

            empty_polls = 0
            value = deserializer(msg.value(), SerializationContext(SOURCE_TOPIC, MessageField.VALUE))
            if process_one(value, redis_client, producer, serializer):
                produced += 1
            consumer.commit(msg)
            processed += 1
    finally:
        consumer.close()

    logger.info("processed %d message(s), produced %d deduped record(s)", processed, produced)
    return processed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--schema-registry-url", default="http://localhost:8081")
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args()
    run(args.bootstrap_servers, args.schema_registry_url, args.max_messages)


if __name__ == "__main__":
    main()
