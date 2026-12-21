import json
from types import SimpleNamespace

import pytest

from src.consumers import kafka_stream_consumer


def make_event(event_id="event-001"):
    return {
        "event_id": event_id,
        "transaction_id": "txn-001",
        "customer_id": "cust-001",
        "amount": 1500.50,
        "currency": "INR",
        "transaction_type": "PAYMENT",
        "merchant": "sample store",
        "payment_method": "UPI",
        "event_timestamp": "2026-12-21T10:00:00Z",
        "status": "SUCCESS",
        "source": "test",
        "schema_version": "1.0",
    }


class FakeKafkaConsumer:
    def __init__(self, messages, **kwargs):
        self.messages = messages
        self.commits = []
        self.closed = False

    def __iter__(self):
        return iter(self.messages)

    def commit(self, offsets):
        self.commits.append(offsets)

    def close(self):
        self.closed = True


def make_message(value, offset=0):
    return SimpleNamespace(
        value=value,
        topic="transactions",
        partition=0,
        offset=offset,
    )


def test_processes_valid_message_and_writes_output(monkeypatch, tmp_path):
    event = make_event()
    consumer = FakeKafkaConsumer(
        [make_message(json.dumps(event).encode("utf-8"))]
    )

    monkeypatch.setattr(
        kafka_stream_consumer,
        "KafkaConsumer",
        lambda *args, **kwargs: consumer,
    )

    output_file = tmp_path / "transactions.jsonl"

    result = kafka_stream_consumer.consume_and_process(
        output_file=str(output_file),
        max_messages=1,
    )

    assert result == (1, 0, 0)

    records = [
        json.loads(line)
        for line in output_file.read_text(encoding="utf-8").splitlines()
    ]

    assert len(records) == 1
    assert records[0]["event_id"] == "event-001"
    assert records[0]["processing_status"] == "PROCESSED"
    assert len(consumer.commits) == 1
    assert consumer.closed is True


def test_skips_duplicate_event(monkeypatch, tmp_path):
    event = make_event()
    message_value = json.dumps(event).encode("utf-8")

    consumer = FakeKafkaConsumer(
        [
            make_message(message_value, offset=0),
            make_message(message_value, offset=1),
        ]
    )

    monkeypatch.setattr(
        kafka_stream_consumer,
        "KafkaConsumer",
        lambda *args, **kwargs: consumer,
    )

    output_file = tmp_path / "transactions.jsonl"

    result = kafka_stream_consumer.consume_and_process(
        output_file=str(output_file),
        max_messages=2,
    )

    assert result == (1, 1, 0)
    assert len(output_file.read_text(encoding="utf-8").splitlines()) == 1
    assert len(consumer.commits) == 2


def test_invalid_message_is_not_committed(monkeypatch, tmp_path):
    consumer = FakeKafkaConsumer(
        [make_message(b"invalid-json")]
    )

    monkeypatch.setattr(
        kafka_stream_consumer,
        "KafkaConsumer",
        lambda *args, **kwargs: consumer,
    )

    output_file = tmp_path / "transactions.jsonl"

    result = kafka_stream_consumer.consume_and_process(
        output_file=str(output_file),
        max_messages=1,
    )

    assert result == (0, 0, 1)
    assert consumer.commits == []
    assert output_file.read_text(encoding="utf-8") == ""


def test_rejects_negative_max_messages():
    with pytest.raises(ValueError, match="Maximum messages cannot be negative"):
        kafka_stream_consumer.consume_and_process(max_messages=-1)
