"""Unit tests for the commit rules in kafka_io.py. No Kafka needed: the
consumer and producer are small fakes that record what was called."""

import pytest

from services.streaming.kafka_io import DeliveryError, consume_loop, produce_and_confirm


class FakeMessage:
    def __init__(self, offset, value=b"v", topic="t", partition=0):
        self._offset, self._value, self._topic, self._partition = offset, value, topic, partition

    def offset(self):
        return self._offset

    def value(self):
        return self._value

    def key(self):
        return None

    def headers(self):
        return None

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def error(self):
        return None


class FakeConsumer:
    """Serves messages from a list in order. seek() moves the read position
    back, like a real consumer does."""

    def __init__(self, messages):
        self.messages = messages
        self.position = 0
        self.committed = []
        self.seeks = []

    def poll(self, _timeout):
        if self.position >= len(self.messages):
            return None
        msg = self.messages[self.position]
        self.position += 1
        return msg

    def commit(self, message, asynchronous):
        assert asynchronous is False
        self.committed.append(message.offset())

    def seek(self, tp):
        self.seeks.append(tp.offset)
        self.position = next(i for i, m in enumerate(self.messages) if m.offset() == tp.offset)


class FakeProducer:
    def __init__(self, error=None, never_confirm=False):
        self.error = error
        self.never_confirm = never_confirm
        self.pending = []
        self.produced = []

    def produce(self, topic, key, value, headers, on_delivery):
        self.produced.append((topic, key, value, headers))
        self.pending.append(on_delivery)

    def flush(self, _timeout):
        if self.never_confirm:
            return len(self.pending)
        for cb in self.pending:
            cb(self.error, None)
        self.pending = []
        return 0


def test_commits_each_message_after_success():
    consumer = FakeConsumer([FakeMessage(0), FakeMessage(1), FakeMessage(2)])
    handled = []
    n = consume_loop(consumer, lambda m: handled.append(m.offset()), max_messages=10, poll_timeout=0)
    assert n == 3
    assert handled == [0, 1, 2]
    assert consumer.committed == [0, 1, 2]


def test_delivery_failure_does_not_commit_and_retries_same_message():
    consumer = FakeConsumer([FakeMessage(0), FakeMessage(1)])
    attempts = {"count": 0}
    sleeps = []

    def handle(msg):
        if msg.offset() == 1 and attempts["count"] < 2:
            attempts["count"] += 1
            raise DeliveryError("broker down")

    n = consume_loop(consumer, handle, max_messages=10, poll_timeout=0, sleep=sleeps.append)
    assert n == 2
    assert consumer.committed == [0, 1]  # offset 1 committed only once it finally succeeded
    assert consumer.seeks == [1, 1]  # rewound to the failed message each time
    assert sleeps == [1.0, 2.0]  # growing backoff


def test_unexpected_error_propagates_without_commit():
    consumer = FakeConsumer([FakeMessage(0)])

    def handle(_msg):
        raise RuntimeError("bug")

    with pytest.raises(RuntimeError):
        consume_loop(consumer, handle, max_messages=10, poll_timeout=0)
    assert consumer.committed == []


def test_produce_and_confirm_succeeds_on_delivery():
    producer = FakeProducer()
    produce_and_confirm(producer, "out", "k", b"v")
    assert producer.produced == [("out", "k", b"v", None)]


def test_produce_and_confirm_raises_on_broker_error():
    with pytest.raises(DeliveryError):
        produce_and_confirm(FakeProducer(error="_MSG_TIMED_OUT"), "out", "k", b"v")


def test_produce_and_confirm_raises_when_never_confirmed():
    with pytest.raises(DeliveryError):
        produce_and_confirm(FakeProducer(never_confirm=True), "out", "k", b"v", timeout=0.01)
