
import json
import random

import pytest

from src.producers.transaction_generator import (
    generate_transaction,
    inject_invalid_event,
    run_generator,
    validate_transaction_event,
)


def test_generate_transaction_has_required_fields():
    event = generate_transaction(rng=random.Random(42))

    required_fields = {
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

    assert required_fields.issubset(event.keys())


def test_generated_transaction_is_valid():
    event = generate_transaction(rng=random.Random(42))

    assert validate_transaction_event(event) is True


def test_negative_amount_is_rejected():
    event = generate_transaction(rng=random.Random(42))
    event["amount"] = -100

    with pytest.raises(ValueError, match="positive"):
        validate_transaction_event(event)


def test_missing_customer_id_is_rejected():
    event = generate_transaction(rng=random.Random(42))
    del event["customer_id"]

    with pytest.raises(ValueError, match="Missing required fields"):
        validate_transaction_event(event)


def test_generator_writes_jsonl_file(tmp_path):
    output_file = tmp_path / "transactions.jsonl"

    generated = run_generator(
        count=3,
        interval_seconds=0,
        output_path=output_file,
        invalid_rate=0,
        seed=42,
    )

    lines = output_file.read_text(
        encoding="utf-8"
    ).splitlines()

    assert generated == 3
    assert len(lines) == 3

    events = [json.loads(line) for line in lines]

    assert all(
        validate_transaction_event(event)
        for event in events
    )


def test_invalid_event_injection_creates_invalid_data():
    event = generate_transaction(rng=random.Random(42))

    corrupted = inject_invalid_event(
        event,
        random.Random(42),
    )

    with pytest.raises(ValueError):
        validate_transaction_event(corrupted)

