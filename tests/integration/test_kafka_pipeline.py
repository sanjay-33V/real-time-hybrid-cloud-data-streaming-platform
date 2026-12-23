
import json
from types import SimpleNamespace

import pytest
from kafka.structs import TopicPartition

from src.consumers import kafka_consumer
from src.producers import kafka_producer


def make_transaction():
    """Create a valid synthetic transaction for testing."""

    return {
        "event_id": "event-test-001",
        "transaction_id": "TXN-TEST001",
        "customer_id": "CUST-000001",
        "amount": 1500.00,
        "currency": "INR",
        "transaction_type": "PURCHASE",
        "merchant": "Amazon",
        "payment_method": "UPI",
        "event_timestamp": "2026-12-21T14:00:00Z",
        "status": "SUCCESS",
        "source": "test-generator",
        "schema_version": "1.0",
    }


class FakeFuture:
    """Simulate Kafka message delivery confirmation."""

    def __init__(self, offset):
        self.offset = offset

    def get(self, timeout=None):
        return SimpleNamespace(
            partition=0,
            offset=self.offset,
        )


class FakeProducer:
    """Simulate a Kafka producer."""

    def __init__(self):
        self.messages = []
        self.closed = False

    def send(self, topic, key, value):
        self.messages.append({
            "topic": topic,
            "key": key,
            "value": value,
        })

        return FakeFuture(len(self.messages) - 1)

    def flush(self, timeout=None):
        pass

    def close(self, timeout=None):
        self.closed = True


class FakeConsumer:
    """Simulate a Kafka consumer."""

    def __init__(self, messages):
        self.messages = messages
        self.committed_offsets = []
        self.closed = False

    def __iter__(self):
        return iter(self.messages)

    def commit(self, offsets=None):
        self.committed_offsets.append(offsets)

    def close(self):
        self.closed = True


def test_deserialize_valid_json():
    event = make_transaction()

    result = kafka_consumer.deserialize_message(
        json.dumps(event).encode("utf-8")
    )

    assert result == event


def test_deserialize_invalid_json():
    with pytest.raises(ValueError):
        kafka_consumer.deserialize_message(
            b"{invalid-json"
        )


def test_deserialize_rejects_non_object():
    with pytest.raises(TypeError):
        kafka_consumer.deserialize_message(
            b'["not", "an", "object"]'
        )


def test_producer_publishes_transactions(monkeypatch):
    fake_producer = FakeProducer()

    monkeypatch.setattr(
        kafka_producer,
        "create_producer",
        lambda bootstrap_servers: fake_producer,
    )

    monkeypatch.setattr(
        kafka_producer,
        "generate_transaction",
        lambda rng, currency, schema_version='1.0': make_transaction(),
    )

    published, failed = kafka_producer.publish_transactions(
        count=3,
        interval_seconds=0,
        seed=42,
        bootstrap_servers="localhost:9092",
        topic="test-transactions",
    )

    assert published == 3
    assert failed == 0
    assert len(fake_producer.messages) == 3

    assert (
        fake_producer.messages[0]["topic"]
        == "test-transactions"
    )

    assert (
        fake_producer.messages[0]["key"]
        == "TXN-TEST001"
    )

    assert fake_producer.closed is True


def test_consumer_processes_valid_transaction(monkeypatch):
    event = make_transaction()

    message = SimpleNamespace(
        topic="transactions",
        value=json.dumps(event).encode("utf-8"),
        offset=0,
        partition=0,
    )

    fake_consumer = FakeConsumer([message])

    monkeypatch.setattr(
        kafka_consumer,
        "create_consumer",
        lambda *args: fake_consumer,
    )

    processed, failed = kafka_consumer.consume_transactions(
        max_messages=1,
    )

    assert processed == 1
    assert failed == 0

    assert len(fake_consumer.committed_offsets) == 1

    committed = fake_consumer.committed_offsets[0]

    assert committed[
        TopicPartition("transactions", 0)
    ].offset == 1

    assert fake_consumer.closed is True


def test_consumer_does_not_commit_invalid_transaction(monkeypatch):
    event = make_transaction()
    event["amount"] = -100

    message = SimpleNamespace(
        topic="transactions",
        value=json.dumps(event).encode("utf-8"),
        offset=0,
        partition=0,
    )

    fake_consumer = FakeConsumer([message])

    monkeypatch.setattr(
        kafka_consumer,
        "create_consumer",
        lambda *args: fake_consumer,
    )

    processed, failed = kafka_consumer.consume_transactions(
        max_messages=1,
    )

    assert processed == 0
    assert failed == 1

    assert fake_consumer.committed_offsets == []

    assert fake_consumer.closed is True

