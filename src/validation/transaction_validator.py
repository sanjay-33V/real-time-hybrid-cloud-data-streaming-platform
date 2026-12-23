from datetime import datetime

from src.validation.schema_registry import validate_schema_fields


def validate_transaction(event: dict) -> None:
    """Validate a transaction against its schema and business rules."""

    if not isinstance(event, dict):
        raise TypeError("Transaction must be a dictionary")

    # Validate schema version and required fields first.
    validate_schema_fields(event)

    if isinstance(event["amount"], bool) or not isinstance(
        event["amount"], (int, float)
    ):
        raise TypeError("Transaction amount must be numeric")

    if event["amount"] <= 0:
        raise ValueError("Transaction amount must be positive")

    for field in ("transaction_id", "customer_id"):
        if not isinstance(event[field], str) or not event[field].strip():
            raise ValueError(f"Invalid {field}")

    if event["currency"] != "INR":
        raise ValueError("Only INR transactions are supported")

    try:
        datetime.fromisoformat(
            event["event_timestamp"].replace("Z", "+00:00")
        )
    except (ValueError, TypeError, AttributeError):
        raise ValueError("Invalid transaction timestamp") from None

    if event["status"] not in {"SUCCESS", "FAILED", "PENDING"}:
        raise ValueError("Invalid transaction status")
