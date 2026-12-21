from datetime import UTC, datetime


def transform_transaction(event: dict) -> dict:
    """Standardize a validated transaction for downstream processing."""

    transformed = event.copy()

    transformed["transaction_id"] = (
        transformed["transaction_id"].strip().upper()
    )

    transformed["customer_id"] = (
        transformed["customer_id"].strip().upper()
    )

    transformed["merchant"] = transformed["merchant"].strip().title()

    transformed["transaction_type"] = (
        transformed["transaction_type"].strip().upper()
    )

    transformed["payment_method"] = (
        transformed["payment_method"].strip().upper()
    )

    transformed["amount"] = round(float(transformed["amount"]), 2)

    timestamp = datetime.fromisoformat(transformed["event_timestamp"])

    transformed["event_timestamp"] = (
        timestamp.astimezone(UTC)
        .isoformat()
        .replace("+00:00", "Z")
    )

    transformed["processed_timestamp"] = (
        datetime.now(UTC).isoformat().replace("+00:00", "Z")
    )

    transformed["processing_status"] = "PROCESSED"

    return transformed
