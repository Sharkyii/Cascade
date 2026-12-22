"""Kafka consumer: news.raw.v1 -> news.deduped.v1.

The dedup decision logic is services/dedup/minhash.py (pure, unit
tested): MinHash over 3-word phrases, near-duplicate at similarity
>= 0.7. This file is the I/O shell: Kafka consume/produce plus the
Redis-backed seen-set and band lookups in services/streaming/redis_dedup.py.

Bad messages (not valid Avro, missing fields) go to news.raw.v1.dlq and
the consumer keeps going; other errors are retried 1s/4s/16s first. See
dlq.py.

At-least-once delivery: the input offset is committed only after Kafka
confirms the deduped record was written (see kafka_io.py). A redelivered
message gets the same dedup decision it got the first time, because the
decision is stored in dd:seen:{content_hash} (see redis_dedup.py).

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

from services.dedup.minhash import signature as minhash_signature
from services.dedup.simhash import simhash, to_signed_64
from services.streaming.dlq import BadMessage, DeadLetterQueue, with_retries_and_dlq
from services.streaming.kafka_io import (
    consume_loop,
    make_avro_deserializer,
    make_avro_producer_pair,
    make_consumer,
    produce_and_confirm,
    schema_path,
)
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

    duplicate_of = None
    try:
        # The MinHash signature is only computed if the content_hash is new.
        duplicate_of = check_and_record(redis_client, value["content_hash"], lambda: minhash_signature(text))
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
        # Required by the news.deduped.v1 schema. Avro's `long` is signed;
        # see simhash.py's to_signed_64 docstring.
        "simhash": to_signed_64(simhash(text)),
        "title": value["title"],
        "body": value["body"],
        "published_ts": value["published_ts"],
        "ingested_ts": value["ingested_ts"],
        "event_ts": value.get("event_ts"),
    }
    out_bytes = serializer(deduped_record, SerializationContext(SINK_TOPIC, MessageField.VALUE))
    produce_and_confirm(producer, SINK_TOPIC, deduped_record["cluster_id"], out_bytes)
    return True


def run(
    bootstrap_servers: str = "localhost:9092",
    schema_registry_url: str = "http://localhost:8081",
    max_messages: int | None = None,
    poll_timeout: float = 2.0,
    group_id: str = GROUP_ID,
) -> int:
    consumer = make_consumer(group_id, bootstrap_servers)
    consumer.subscribe([SOURCE_TOPIC])

    deserializer = make_avro_deserializer(schema_registry_url, schema_path("news_raw_v1.avsc"))
    producer, serializer = make_avro_producer_pair(
        schema_registry_url, schema_path("news_deduped_v1.avsc"), bootstrap_servers
    )
    dlq = DeadLetterQueue(producer, SOURCE_TOPIC, group_id)
    redis_client = client_from_env()
    produced = 0

    def handle(msg) -> None:
        nonlocal produced
        value = deserializer(msg.value(), SerializationContext(SOURCE_TOPIC, MessageField.VALUE))
        if value is None:
            raise BadMessage("empty message value")
        if process_one(value, redis_client, producer, serializer):
            produced += 1

    try:
        processed = consume_loop(consumer, with_retries_and_dlq(handle, dlq), max_messages, poll_timeout)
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
