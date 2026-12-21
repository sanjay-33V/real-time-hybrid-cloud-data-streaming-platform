import pytest

from src.processors.stream_processor import TransactionProcessor


def make_transaction(event_id="event-test-001"):
    return {
        "event_id": event_id,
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


def test_processes_valid_transaction():
    processor = TransactionProcessor()

    result = processor.process(make_transaction())

    assert result["processing_status"] == "PROCESSED"
    assert processor.processed_count == 1


def test_detects_duplicate_event():
    processor = TransactionProcessor()
    event = make_transaction()

    processor.process(event)
    result = processor.process(event)

    assert result is None
    assert processor.duplicate_count == 1
    assert processor.processed_count == 1


def test_rejects_invalid_transaction():
    processor = TransactionProcessor()
    event = make_transaction()
    event["amount"] = -100

    with pytest.raises(ValueError):
        processor.process(event)

    assert processor.rejected_count == 1


def test_cache_removes_oldest_event():
    processor = TransactionProcessor(max_cache_size=2)

    processor.process(make_transaction("event-1"))
    processor.process(make_transaction("event-2"))
    processor.process(make_transaction("event-3"))

    assert len(processor.seen_event_ids) == 2
    assert "event-1" not in processor.seen_event_ids


def test_rejects_invalid_cache_size():
    with pytest.raises(ValueError, match="positive"):
        TransactionProcessor(max_cache_size=0)


def test_processing_statistics():
    processor = TransactionProcessor()

    processor.process(make_transaction("event-1"))
    processor.process(make_transaction("event-1"))

    invalid_event = make_transaction("event-2")
    invalid_event["amount"] = 0

    with pytest.raises(ValueError):
        processor.process(invalid_event)

    assert processor.processed_count == 1
    assert processor.duplicate_count == 1
    assert processor.rejected_count == 1
