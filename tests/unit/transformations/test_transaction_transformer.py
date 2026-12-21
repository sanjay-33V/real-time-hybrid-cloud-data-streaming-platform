from src.transformations.transaction_transformer import transform_transaction


def make_transaction():
    return {
        "event_id": "event-test-001",
        "transaction_id": " txn-test001 ",
        "customer_id": " cust-000001 ",
        "amount": 1500.567,
        "currency": "INR",
        "transaction_type": "purchase",
        "merchant": "amazon india",
        "payment_method": "upi",
        "event_timestamp": "2026-12-21T14:00:00+05:30",
        "status": "SUCCESS",
        "source": "test-generator",
        "schema_version": "1.0",
    }


def test_normalizes_transaction_fields():
    result = transform_transaction(make_transaction())

    assert result["transaction_id"] == "TXN-TEST001"
    assert result["customer_id"] == "CUST-000001"
    assert result["merchant"] == "Amazon India"
    assert result["transaction_type"] == "PURCHASE"
    assert result["payment_method"] == "UPI"


def test_rounds_transaction_amount():
    result = transform_transaction(make_transaction())

    assert result["amount"] == 1500.57


def test_converts_timestamp_to_utc():
    result = transform_transaction(make_transaction())

    assert result["event_timestamp"] == "2026-12-21T08:30:00Z"


def test_adds_processing_metadata():
    result = transform_transaction(make_transaction())

    assert result["processing_status"] == "PROCESSED"
    assert "processed_timestamp" in result


def test_preserves_original_transaction():
    original = make_transaction()
    original_copy = original.copy()

    transform_transaction(original)

    assert original == original_copy
