"""Kafka consumer: news.deduped.v1 -> news.resolved.v1.

The resolution decision logic is entirely
services/entity_resolution/resolver.py's resolve() (pure chain, unit
tested, untouched here). This file is the I/O shell: Kafka
consume/produce plus the Redis alias cache and Neo4j fulltext lookups in
services/streaming/redis_entity_cache.py and neo4j_entity_lookup.py.

Bad messages (not valid Avro, missing fields) go to news.deduped.v1.dlq and
the consumer keeps going; other errors are retried 1s/4s/16s first. See
dlq.py.

At-least-once delivery: the input offset is committed only after Kafka
confirms the resolved record was written (see kafka_io.py).

Neo4j being down degrades rather than stops processing (spec section 12),
but honestly, not via the "materialized security-master state" the spec
describes -- that would need a local read-model kept in sync from
security.master.v1, which isn't built yet. What's actually implemented:
if Neo4j is unavailable, mention detection and the graph/fuzzy lookups
are skipped, the message is marked unresolved (never auto-published,
per spec section 8.2), and it still gets produced -- so no message is
dropped, but resolution quality genuinely degrades until Neo4j is back.
Flagged here rather than overclaiming the fallback the spec envisioned.

Known simplification: unresolved records all key on the literal string
"UNRESOLVED" for news.resolved.v1's partition key (primary_isin). At low
volume this is fine; at real volume it would hot-partition every
unresolved message onto the same partition, which is a real limitation
to fix before this handles production traffic.

    python -m services.streaming.entity_resolution_consumer
    python -m services.streaming.entity_resolution_consumer --max-messages 50
"""

import argparse
import logging

import neo4j.exceptions
import redis as redis_lib
from confluent_kafka.serialization import MessageField, SerializationContext

from services.entity_resolution.resolver import ResolutionResult, normalize_name, resolve
from services.streaming.dlq import BadMessage, DeadLetterQueue, with_retries_and_dlq
from services.streaming.kafka_io import (
    consume_loop,
    make_avro_deserializer,
    make_avro_producer_pair,
    make_consumer,
    produce_and_confirm,
    schema_path,
)
from services.streaming.neo4j_entity_lookup import driver_from_env, find_mention, make_lookups
from services.streaming.redis_dedup import client_from_env
from services.streaming.redis_entity_cache import get_alias_isin, set_alias_isin

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("entity_resolution_consumer")

SOURCE_TOPIC = "news.deduped.v1"
SINK_TOPIC = "news.resolved.v1"
GROUP_ID = "cascade-entity-resolution-consumer"
UNRESOLVED_KEY = "UNRESOLVED"


# Neo4j raises Neo4jError for query problems and DriverError (e.g.
# ServiceUnavailable, SessionExpired) when the server is down or the
# connection drops. Both mean "degrade", not "crash".
NEO4J_ERRORS = (neo4j.exceptions.Neo4jError, neo4j.exceptions.DriverError)


def _degrading(fn, fallback, errors, what: str, content_hash: str):
    """Wrap a lookup so that an outage returns `fallback` instead of
    raising. The lookups run inside resolve(), so they need their own
    guard: a try/except around creating them doesn't catch anything."""

    def wrapped(arg):
        try:
            return fn(arg)
        except errors as exc:
            logger.warning("%s unavailable (%s); degrading for %s", what, exc, content_hash)
            return fallback

    return wrapped


def resolve_one(value: dict, redis_client: redis_lib.Redis, neo4j_driver) -> ResolutionResult:
    content_hash = value["content_hash"]
    text = f"{value['title']}\n{value['body']}"

    mention = _degrading(lambda t: find_mention(neo4j_driver, t), None, NEO4J_ERRORS, "Neo4j", content_hash)(text)
    if not mention:
        return ResolutionResult(isin=None, confidence=0.0, method="unresolved")

    raw_graph_lookup, raw_fuzzy_lookup = make_lookups(neo4j_driver)
    graph_lookup = _degrading(raw_graph_lookup, None, NEO4J_ERRORS, "Neo4j", content_hash)
    fuzzy_lookup = _degrading(raw_fuzzy_lookup, [], NEO4J_ERRORS, "Neo4j", content_hash)
    cache_lookup = _degrading(
        lambda n: get_alias_isin(redis_client, n), None, redis_lib.RedisError, "Redis", content_hash
    )

    result = resolve(mention, cache_lookup, graph_lookup, fuzzy_lookup)

    if result.isin and result.method != "cache":
        try:
            set_alias_isin(redis_client, normalize_name(mention), result.isin)
        except redis_lib.RedisError as exc:
            logger.warning("Redis unavailable (%s); skipping alias cache write", exc)

    return result


def process_one(value: dict, redis_client: redis_lib.Redis, neo4j_driver, producer, serializer) -> None:
    result = resolve_one(value, redis_client, neo4j_driver)

    resolved_record = {
        "primary_isin": result.isin or UNRESOLVED_KEY,
        "cluster_id": value["cluster_id"],
        "content_hash": value["content_hash"],
        "mentioned_isins": [result.isin] if result.isin else [],
        "entity_confidence": result.confidence,
        "resolution_method": result.method,
        "title": value["title"],
        "body": value["body"],
        "published_ts": value["published_ts"],
        "ingested_ts": value["ingested_ts"],
        "event_ts": value.get("event_ts"),
    }
    out_bytes = serializer(resolved_record, SerializationContext(SINK_TOPIC, MessageField.VALUE))
    produce_and_confirm(producer, SINK_TOPIC, resolved_record["primary_isin"], out_bytes)


def run(
    bootstrap_servers: str = "localhost:9092",
    schema_registry_url: str = "http://localhost:8081",
    max_messages: int | None = None,
    poll_timeout: float = 2.0,
    group_id: str = GROUP_ID,
) -> int:
    consumer = make_consumer(group_id, bootstrap_servers)
    consumer.subscribe([SOURCE_TOPIC])

    deserializer = make_avro_deserializer(schema_registry_url, schema_path("news_deduped_v1.avsc"))
    producer, serializer = make_avro_producer_pair(
        schema_registry_url, schema_path("news_resolved_v1.avsc"), bootstrap_servers
    )
    dlq = DeadLetterQueue(producer, SOURCE_TOPIC, group_id)
    redis_client = client_from_env()
    neo4j_driver = driver_from_env()

    def handle(msg) -> None:
        value = deserializer(msg.value(), SerializationContext(SOURCE_TOPIC, MessageField.VALUE))
        if value is None:
            raise BadMessage("empty message value")
        process_one(value, redis_client, neo4j_driver, producer, serializer)

    try:
        processed = consume_loop(consumer, with_retries_and_dlq(handle, dlq), max_messages, poll_timeout)
    finally:
        consumer.close()
        neo4j_driver.close()

    logger.info("processed %d message(s)", processed)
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
