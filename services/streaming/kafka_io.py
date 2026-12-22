"""Shared Kafka plumbing for the streaming consumers.

Delivery guarantee: at-least-once. The rule every consumer follows is

    1. read a message
    2. do the work and produce the output
    3. wait until Kafka confirms the output was written
    4. only then commit the input offset

If anything fails between 1 and 4 the offset is not committed, the consumer
rewinds to that message, and it is processed again. A message can
therefore be processed more than once, but never zero times. Repeats are
harmless because every downstream write is idempotent on content_hash
(Redis SETNX, Postgres ON CONFLICT DO NOTHING).
"""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Callable

from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer

logger = logging.getLogger("kafka_io")

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent

# librdkafka gives up on a message after this long and reports an error to
# the delivery callback. Keeping it short means a broker outage shows up
# as a clear failure within ~30s instead of a silent 5-minute hang.
MESSAGE_TIMEOUT_MS = 30_000
MAX_BACKOFF_SECONDS = 30.0


class RedeliverLater(Exception):
    """Something we depend on is down (Kafka, Postgres). The message itself
    is fine: don't commit, rewind, wait, and process it again."""


class DeliveryError(RedeliverLater):
    """Kafka did not confirm that a produced message was written."""


def schema_path(name: str) -> str:
    return str(_REPO_ROOT / "schemas" / "avro" / name)


def make_consumer(group_id: str, bootstrap_servers: str = "localhost:9092") -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # we commit by hand, after the output is confirmed
        }
    )


def make_producer(bootstrap_servers: str = "localhost:9092") -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,  # broker drops retried duplicates within one producer session
            "message.timeout.ms": MESSAGE_TIMEOUT_MS,
        }
    )


def make_avro_deserializer(schema_registry_url: str, schema_file: str) -> AvroDeserializer:
    registry = SchemaRegistryClient({"url": schema_registry_url})
    with open(schema_file, encoding="utf-8") as f:
        schema_json = f.read()
    return AvroDeserializer(registry, schema_json)


def make_avro_producer_pair(
    schema_registry_url: str,
    schema_file: str,
    bootstrap_servers: str = "localhost:9092",
) -> tuple[Producer, AvroSerializer]:
    registry = SchemaRegistryClient({"url": schema_registry_url})
    with open(schema_file, encoding="utf-8") as f:
        schema_json = f.read()
    serializer = AvroSerializer(registry, schema_json)
    return make_producer(bootstrap_servers), serializer


def produce_and_confirm(
    producer: Producer,
    topic: str,
    key: str | bytes | None,
    value: bytes | None,
    headers: list[tuple[str, bytes]] | None = None,
    timeout: float = MESSAGE_TIMEOUT_MS / 1000 + 5,
) -> None:
    """Produce one message and block until Kafka confirms it. Raises
    DeliveryError if the broker reports an error or nothing is confirmed
    within `timeout` seconds."""
    result: dict = {}

    def _on_delivery(err, _msg) -> None:
        result["err"] = err
        result["done"] = True

    producer.produce(topic=topic, key=key, value=value, headers=headers, on_delivery=_on_delivery)
    deadline = time.monotonic() + timeout
    while not result.get("done"):
        if time.monotonic() >= deadline:
            raise DeliveryError(f"no delivery confirmation from {topic} within {timeout:.0f}s")
        producer.flush(1.0)
    if result["err"] is not None:
        raise DeliveryError(f"delivery to {topic} failed: {result['err']}")


def commit(consumer: Consumer, msg: Message) -> bool:
    """Commit `msg`'s offset synchronously. A failed commit is logged, not
    raised: the output is already written, so the worst case is that this
    message is redelivered and written again, which is harmless."""
    try:
        consumer.commit(message=msg, asynchronous=False)
        return True
    except KafkaException as exc:
        logger.warning("offset commit failed (%s); message may be redelivered", exc)
        return False


def rewind(consumer: Consumer, msg: Message) -> None:
    """Move the consumer back to `msg` so the next poll returns it again."""
    try:
        consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
    except KafkaException as exc:
        # The partition was probably revoked during the outage. When it is
        # assigned again, consumption restarts from the last committed
        # offset, which is still at or before this message.
        logger.warning("seek failed (%s); relying on committed offset", exc)


def consume_loop(
    consumer: Consumer,
    handle_message: Callable[[Message], None],
    max_messages: int | None = None,
    poll_timeout: float = 2.0,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Poll, handle, commit. Returns the number of messages committed.

    `handle_message` does the work for one message, including producing and
    confirming its output. If it raises RedeliverLater, the offset is not
    committed and the same message is retried after a growing backoff (1s,
    2s, 4s ... capped at 30s), for as long as the outage lasts. Any other
    exception propagates.

    With `max_messages` set, the loop also stops after two empty polls in a
    row, so bounded runs end when the topic is drained.
    """
    committed = 0
    empty_polls = 0
    backoff = 1.0
    while max_messages is None or committed < max_messages:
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

        try:
            handle_message(msg)
        except RedeliverLater as exc:
            logger.warning(
                "%s [%d] offset %d not committed (%s); retrying in %.0fs",
                msg.topic(), msg.partition(), msg.offset(), exc, backoff,
            )
            rewind(consumer, msg)
            sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
            continue

        backoff = 1.0
        commit(consumer, msg)
        committed += 1
    return committed
