import pytest

from src.validation.transaction_validator import validate_transaction


@pytest.fixture
def valid_transaction():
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


def test_valid_transaction(valid_transaction):
    assert validate_transaction(valid_transaction) is None


def test_rejects_non_dictionary():
    with pytest.raises(TypeError):
        validate_transaction("invalid")


def test_rejects_missing_field(valid_transaction):
    del valid_transaction["customer_id"]

    with pytest.raises(ValueError, match="Missing required fields"):
        validate_transaction(valid_transaction)


@pytest.mark.parametrize("amount", [0, -100])
def test_rejects_non_positive_amount(valid_transaction, amount):
    valid_transaction["amount"] = amount

    with pytest.raises(ValueError, match="positive"):
        validate_transaction(valid_transaction)


def test_rejects_boolean_amount(valid_transaction):
    valid_transaction["amount"] = True

    with pytest.raises(TypeError, match="numeric"):
        validate_transaction(valid_transaction)


def test_rejects_invalid_currency(valid_transaction):
    valid_transaction["currency"] = "USD"

    with pytest.raises(ValueError, match="INR"):
        validate_transaction(valid_transaction)


def test_rejects_invalid_timestamp(valid_transaction):
    valid_transaction["event_timestamp"] = "not-a-timestamp"

    with pytest.raises(ValueError, match="timestamp"):
        validate_transaction(valid_transaction)


def test_rejects_invalid_status(valid_transaction):
    valid_transaction["status"] = "UNKNOWN"

    with pytest.raises(ValueError, match="status"):
        validate_transaction(valid_transaction)
