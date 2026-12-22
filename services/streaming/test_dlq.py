"""Retry and DLQ rules from dlq.py, with fakes (no Kafka needed)."""

import pytest
from confluent_kafka.serialization import SerializationError

from services.streaming.dlq import BadMessage, DeadLetterQueue, with_retries_and_dlq
from services.streaming.kafka_io import DeliveryError, consume_loop
from services.streaming.test_kafka_io import FakeConsumer, FakeMessage, FakeProducer


def make_dlq(producer=None):
    return DeadLetterQueue(producer or FakeProducer(), "news.raw.v1", "test-group")


def test_bad_message_goes_to_dlq_without_retry():
    producer = FakeProducer()
    sleeps = []

    def handle(_msg):
        raise SerializationError("unknown magic byte")

    with_retries_and_dlq(handle, make_dlq(producer), sleep=sleeps.append)(FakeMessage(7, value=b"garbage"))
    assert sleeps == []
    topic, _key, value, headers = producer.produced[0]
    assert topic == "news.raw.v1.dlq"
    assert value == b"garbage"  # original bytes, untouched, so it can be replayed
    h = dict(headers)
    assert h["dlq.error.class"] == b"SerializationError"
    assert h["dlq.original.offset"] == b"7"
    assert h["dlq.attempts"] == b"1"


def test_unknown_error_retried_three_times_then_dlq():
    producer = FakeProducer()
    sleeps = []
    calls = []

    def handle(_msg):
        calls.append(1)
        raise RuntimeError("flaky")

    with_retries_and_dlq(handle, make_dlq(producer), sleep=sleeps.append)(FakeMessage(0))
    assert len(calls) == 4  # first try + 3 retries
    assert sleeps == [1, 4, 16]
    assert dict(producer.produced[0][3])["dlq.attempts"] == b"4"


def test_error_that_clears_on_retry_does_not_go_to_dlq():
    producer = FakeProducer()
    calls = []

    def handle(_msg):
        calls.append(1)
        if len(calls) < 2:
            raise RuntimeError("flaky")

    with_retries_and_dlq(handle, make_dlq(producer), sleep=lambda _s: None)(FakeMessage(0))
    assert producer.produced == []


def test_outage_is_not_sent_to_dlq():
    producer = FakeProducer()

    def handle(_msg):
        raise DeliveryError("broker down")

    with pytest.raises(DeliveryError):
        with_retries_and_dlq(handle, make_dlq(producer))(FakeMessage(0))
    assert producer.produced == []


def test_consumer_keeps_running_after_a_bad_message():
    consumer = FakeConsumer([FakeMessage(0), FakeMessage(1, value=b"bad"), FakeMessage(2)])
    producer = FakeProducer()
    handled = []

    def handle(msg):
        if msg.value() == b"bad":
            raise BadMessage("bad")
        handled.append(msg.offset())

    n = consume_loop(consumer, with_retries_and_dlq(handle, make_dlq(producer)), max_messages=10, poll_timeout=0)
    assert n == 3
    assert handled == [0, 2]
    assert consumer.committed == [0, 1, 2]  # the bad one is committed once it's safely in the DLQ
    assert len(producer.produced) == 1
