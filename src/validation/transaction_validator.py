from datetime import datetime

REQUIRED_FIELDS = {
    "event_id",
    "transaction_id",
    "customer_id",
    "amount",
    "currency",
    "transaction_type",
    "merchant",
    "payment_method",
    "event_timestamp",
    "status",
    "source",
    "schema_version",
}


def validate_transaction(event: dict) -> None:
    """Validate a transaction event before stream processing."""

    if not isinstance(event, dict):
        raise TypeError("Transaction must be a dictionary")

    missing_fields = REQUIRED_FIELDS - event.keys()

    if missing_fields:
        raise ValueError(
            f"Missing required fields: {sorted(missing_fields)}"
        )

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
        datetime.fromisoformat(event["event_timestamp"])
    except (ValueError, TypeError):
        raise ValueError("Invalid transaction timestamp") from None

    if event["status"] not in {"SUCCESS", "FAILED", "PENDING"}:
        raise ValueError("Invalid transaction status")
