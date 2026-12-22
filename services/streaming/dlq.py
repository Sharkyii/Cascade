"""Retries and the dead-letter queue (DLQ) for the streaming consumers.

Every consumer wraps its per-message handler with `with_retries_and_dlq`.
What happens to a message depends on what went wrong:

  * Something we depend on is down (Kafka, Postgres): kafka_io.RedeliverLater.
    Not the message's fault, so it never goes to the DLQ. The consumer
    rewinds and retries until the dependency is back (consumer lag grows
    and is visible, which is the point).
  * The message itself is bad (can't be decoded as Avro, missing or wrongly
    typed fields): retrying can't fix it, so it goes straight to the DLQ.
  * Anything else (an unexpected error, maybe a bug): retried 3 times with
    1s/4s/16s backoff (docs/FAILURE_MODES.md), then sent to the DLQ.

After a message is safely in the DLQ, its offset is committed and the
consumer moves on, so one bad message never blocks its partition.

DLQ topic: `<source topic>.dlq` (the topics already exist, see
kafka/scripts/create-topics.sh). The DLQ message is the original key and
the original bytes, untouched, so it can be replayed as-is. Why it failed
is in the headers:

    dlq.error.class, dlq.error.message, dlq.original.topic,
    dlq.original.partition, dlq.original.offset, dlq.consumer.group,
    dlq.attempts, dlq.failed.at.ms

Inspect or replay a DLQ:

    python -m services.streaming.dlq show news.raw.v1.dlq
    python -m services.streaming.dlq replay news.raw.v1.dlq   # after fixing the cause
"""

from __future__ import annotations

import argparse
import logging
import time
from typing import Callable

from confluent_kafka import Message, Producer
from confluent_kafka.serialization import SerializationError

from services.streaming.kafka_io import (
    RedeliverLater,
    consume_loop,
    make_consumer,
    make_producer,
    produce_and_confirm,
)

logger = logging.getLogger("dlq")

RETRY_DELAYS_SECONDS = (1, 4, 16)
MAX_ERROR_MESSAGE_CHARS = 1000


class BadMessage(Exception):
    """Raise from a handler when the message content is invalid and a retry
    can't help (for example a value the database rejects)."""


# A message that fails with one of these goes to the DLQ without retrying.
BAD_MESSAGE_ERRORS: tuple[type[BaseException], ...] = (
    BadMessage,
    SerializationError,  # not valid Avro / unknown schema id / wrong magic byte
    KeyError,  # a required field is missing
    TypeError,  # a field has the wrong type
    ValueError,
)


def dlq_topic_for(source_topic: str) -> str:
    return f"{source_topic}.dlq"


class DeadLetterQueue:
    def __init__(self, producer: Producer, source_topic: str, group_id: str):
        self.producer = producer
        self.topic = dlq_topic_for(source_topic)
        self.group_id = group_id
        self.sent = 0

    def send(self, msg: Message, exc: BaseException, attempts: int) -> None:
        headers = [
            ("dlq.error.class", type(exc).__name__.encode()),
            ("dlq.error.message", str(exc)[:MAX_ERROR_MESSAGE_CHARS].encode()),
            ("dlq.original.topic", msg.topic().encode()),
            ("dlq.original.partition", str(msg.partition()).encode()),
            ("dlq.original.offset", str(msg.offset()).encode()),
            ("dlq.consumer.group", self.group_id.encode()),
            ("dlq.attempts", str(attempts).encode()),
            ("dlq.failed.at.ms", str(int(time.time() * 1000)).encode()),
        ]
        # If this raises DeliveryError, Kafka is down: the message is
        # rewound and retried like any other outage, never lost.
        produce_and_confirm(self.producer, self.topic, msg.key(), msg.value(), headers=headers)
        self.sent += 1
        logger.error(
            "sent %s [%d] offset %d to %s after %d attempt(s): %s: %s",
            msg.topic(), msg.partition(), msg.offset(), self.topic, attempts, type(exc).__name__, exc,
        )


def with_retries_and_dlq(
    handle: Callable[[Message], None],
    dlq: DeadLetterQueue,
    sleep: Callable[[float], None] = time.sleep,
) -> Callable[[Message], None]:
    """Wrap a per-message handler with the retry and DLQ rules above."""

    def wrapped(msg: Message) -> None:
        attempt = 0
        while True:
            attempt += 1
            try:
                handle(msg)
                return
            except RedeliverLater:
                raise  # an outage, not a bad message: consume_loop rewinds and waits
            except BAD_MESSAGE_ERRORS as exc:
                dlq.send(msg, exc, attempt)
                return
            except Exception as exc:  # noqa: BLE001 -- unknown errors get retried, then DLQ'd
                if attempt > len(RETRY_DELAYS_SECONDS):
                    dlq.send(msg, exc, attempt)
                    return
                delay = RETRY_DELAYS_SECONDS[attempt - 1]
                logger.warning(
                    "attempt %d on %s [%d] offset %d failed (%s: %s); retrying in %ds",
                    attempt, msg.topic(), msg.partition(), msg.offset(), type(exc).__name__, exc, delay,
                )
                sleep(delay)

    return wrapped


def _headers(msg: Message) -> dict[str, str]:
    return {k: (v or b"").decode(errors="replace") for k, v in (msg.headers() or [])}


def show(dlq_topic: str, bootstrap_servers: str) -> int:
    """Print every message in a DLQ without committing anything."""
    consumer = make_consumer(f"cascade-dlq-show-{time.time_ns()}", bootstrap_servers)
    consumer.subscribe([dlq_topic])
    count = 0
    empty = 0
    try:
        while empty < 2:
            msg = consumer.poll(2.0)
            if msg is None:
                empty += 1
                continue
            if msg.error():
                continue
            empty = 0
            count += 1
            h = _headers(msg)
            print(
                f"[{msg.partition()}:{msg.offset()}] from {h.get('dlq.original.topic')} "
                f"offset {h.get('dlq.original.offset')} ({h.get('dlq.attempts')} attempts): "
                f"{h.get('dlq.error.class')}: {h.get('dlq.error.message')}"
            )
    finally:
        consumer.close()
    print(f"{count} message(s) in {dlq_topic}")
    return count


def replay(dlq_topic: str, bootstrap_servers: str) -> int:
    """Re-send every DLQ message to the topic it originally came from, then
    commit, so each one is replayed once. Run this after fixing whatever
    made them fail."""
    consumer = make_consumer("cascade-dlq-replay", bootstrap_servers)
    consumer.subscribe([dlq_topic])
    producer = make_producer(bootstrap_servers)

    def handle(msg: Message) -> None:
        original = _headers(msg).get("dlq.original.topic")
        if not original:
            raise BadMessage("DLQ message has no dlq.original.topic header")
        produce_and_confirm(producer, original, msg.key(), msg.value())

    try:
        n = consume_loop(consumer, handle, max_messages=10**9, poll_timeout=2.0)
    finally:
        consumer.close()
    print(f"replayed {n} message(s) from {dlq_topic}")
    return n


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Inspect or replay a dead-letter topic.")
    parser.add_argument("command", choices=["show", "replay"])
    parser.add_argument("dlq_topic", help="e.g. news.raw.v1.dlq")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    args = parser.parse_args()
    if args.command == "show":
        show(args.dlq_topic, args.bootstrap_servers)
    else:
        replay(args.dlq_topic, args.bootstrap_servers)


if __name__ == "__main__":
    main()
