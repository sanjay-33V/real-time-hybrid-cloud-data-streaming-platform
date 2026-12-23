"""
Transaction schema registry.

Version 1.0: Existing transaction event structure.
Version 2.0: Adds optional device_type metadata.
"""

BASE_REQUIRED_FIELDS = {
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

SCHEMA_REGISTRY = {
    "1.0": {
        "required_fields": BASE_REQUIRED_FIELDS,
        "optional_fields": set(),
    },
    "2.0": {
        "required_fields": BASE_REQUIRED_FIELDS,
        "optional_fields": {"device_type"},
    },
}

SUPPORTED_SCHEMA_VERSIONS = tuple(SCHEMA_REGISTRY.keys())


def get_schema_definition(schema_version: str) -> dict:
    """Return the schema definition for a supported version."""

    if not isinstance(schema_version, str):
        raise ValueError("Schema version must be a string")

    schema = SCHEMA_REGISTRY.get(schema_version)

    if schema is None:
        raise ValueError(
            f"Unsupported schema version: {schema_version}. "
            f"Supported versions: {', '.join(SUPPORTED_SCHEMA_VERSIONS)}"
        )

    return schema


def validate_schema_fields(event: dict) -> None:
    """Validate required fields against the event's schema version."""

    if not isinstance(event, dict):
        raise TypeError("Transaction must be a dictionary")

    schema_version = event.get("schema_version")
    schema = get_schema_definition(schema_version)

    missing_fields = schema["required_fields"] - event.keys()

    if missing_fields:
        raise ValueError(
            f"Missing required fields in schema {schema_version}: "
            f"{sorted(missing_fields)}"
        )
