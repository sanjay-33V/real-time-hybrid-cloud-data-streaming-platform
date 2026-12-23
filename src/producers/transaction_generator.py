import argparse
import json
import random
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import yaml

from src.validation.schema_registry import validate_schema_fields

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_FILE = PROJECT_ROOT / "config" / "generator_config.yaml"

MERCHANTS = [
    "Amazon",
    "Flipkart",
    "Reliance Digital",
    "Myntra",
    "Swiggy",
    "BigBasket",
    "Zomato",
]

PAYMENT_METHODS = [
    "UPI",
    "CARD",
    "NET_BANKING",
    "WALLET",
]

TRANSACTION_TYPES = [
    "PURCHASE",
    "REFUND",
    "TRANSFER",
]

TRANSACTION_STATUSES = [
    "SUCCESS",
    "FAILED",
    "PENDING",
]

DEVICE_TYPES = ["MOBILE", "DESKTOP", "TABLET"]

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


def load_config():
    """Load generator settings from YAML."""
    with CONFIG_FILE.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    return config["generator"]


def generate_transaction(rng=None, currency="INR", schema_version="1.0"):
    """Generate one synthetic transaction event."""

    if rng is None:
        rng = random.Random()

    event_time = datetime.now(UTC)

    event = {
        "event_id": str(uuid.uuid4()),
        "transaction_id": f"TXN-{uuid.uuid4().hex[:12].upper()}",
        "customer_id": f"CUST-{rng.randint(1, 1000):06d}",
        "amount": round(rng.uniform(50, 100000), 2),
        "currency": currency,
        "transaction_type": rng.choice(TRANSACTION_TYPES),
        "merchant": rng.choice(MERCHANTS),
        "payment_method": rng.choice(PAYMENT_METHODS),
        "event_timestamp": (
            event_time.isoformat().replace("+00:00", "Z")
        ),
        "status": rng.choice(TRANSACTION_STATUSES),
        "source": "synthetic-transaction-generator",
        "schema_version": schema_version,
    }

    if schema_version == "2.0":
        event["device_type"] = rng.choice(DEVICE_TYPES)

    validate_schema_fields(event)
    return event


def validate_transaction_event(event):
    """Check the basic transaction event contract."""

    if not isinstance(event, dict):
        raise TypeError("Event must be a dictionary")

    missing_fields = REQUIRED_FIELDS - event.keys()

    if missing_fields:
        raise ValueError(
            f"Missing required fields: {sorted(missing_fields)}"
        )

    validate_schema_fields(event)

    if isinstance(event["amount"], bool) or not isinstance(event["amount"], (int, float)):
        raise TypeError("Transaction amount must be numeric")

    if event["amount"] <= 0:
        raise ValueError("Transaction amount must be positive")

    if event["currency"] != "INR":
        raise ValueError("Currency must be INR")

    if not isinstance(event["customer_id"], str):
        raise TypeError("Customer ID must be a string")

    if not event["customer_id"]:
        raise ValueError("Customer ID cannot be empty")

    try:
        timestamp = event["event_timestamp"].replace(
            "Z", "+00:00"
        )
        parsed_timestamp = datetime.fromisoformat(timestamp)

        if parsed_timestamp.tzinfo is None:
            raise ValueError("Timestamp must include a timezone")

    except (AttributeError, TypeError):
        raise ValueError("Invalid event timestamp")

    except ValueError as exc:
        raise ValueError("Invalid event timestamp") from exc

    return True


def inject_invalid_event(event, rng):
    """Intentionally corrupt an event for later data-quality testing."""

    corrupted_event = event.copy()

    corruption = rng.choice([
        "missing_customer",
        "negative_amount",
    ])

    if corruption == "missing_customer":
        del corrupted_event["customer_id"]

    elif corruption == "negative_amount":
        corrupted_event["amount"] = -100.00

    return corrupted_event


def run_generator(
    count,
    interval_seconds,
    output_path,
    invalid_rate,
    seed,
    currency="INR",
    schema_version="1.0",
):
    """Generate events and save them as JSON Lines."""

    if count < 0:
        raise ValueError("Count cannot be negative")

    if interval_seconds < 0:
        raise ValueError("Interval cannot be negative")

    if not 0 <= invalid_rate <= 1:
        raise ValueError("Invalid rate must be between 0 and 1")

    rng = random.Random(seed)

    output_path = Path(output_path)

    if not output_path.is_absolute():
        output_path = PROJECT_ROOT / output_path

    output_path.parent.mkdir(parents=True, exist_ok=True)

    generated = 0

    with output_path.open("w", encoding="utf-8") as file:
        while count == 0 or generated < count:

            event = generate_transaction(
                rng=rng,
                currency=currency,
                schema_version=schema_version,
            )

            if rng.random() < invalid_rate:
                event = inject_invalid_event(event, rng)

            line = json.dumps(event, ensure_ascii=False)

            file.write(line + "\n")
            file.flush()

            print(line, flush=True)

            generated += 1

            if count == 0 or generated < count:
                time.sleep(interval_seconds)

    return generated


def main():
    config = load_config()

    parser = argparse.ArgumentParser(
        description="Real-time synthetic transaction generator"
    )

    parser.add_argument("--count", type=int, default=None)
    parser.add_argument("--interval", type=float, default=None)
    parser.add_argument("--output", type=str, default=None)
    parser.add_argument("--invalid-rate", type=float, default=None)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--schema-version", choices=["1.0", "2.0"], default=None)

    args = parser.parse_args()

    count = (
        config["count"] if args.count is None else args.count
    )
    interval = (
        config["interval_seconds"]
        if args.interval is None
        else args.interval
    )
    output = (
        config["output_file"]
        if args.output is None
        else args.output
    )
    invalid_rate = (
        config["invalid_rate"]
        if args.invalid_rate is None
        else args.invalid_rate
    )
    seed = config["seed"] if args.seed is None else args.seed
    schema_version = config.get("schema_version", "1.0") if args.schema_version is None else args.schema_version

    print("Starting transaction event generator...")
    print(f"Events requested: {count}")
    print(f"Interval: {interval} seconds")
    print(f"Invalid event rate: {invalid_rate}")
    print(f"Schema version: {schema_version}")
    print(f"Output file: {output}")
    print("-" * 50)

    generated = run_generator(
        count=count,
        interval_seconds=interval,
        output_path=output,
        invalid_rate=invalid_rate,
        seed=seed,
        currency=config["currency"],
        schema_version=schema_version,
    )

    print("-" * 50)
    print(f"Generation completed: {generated} events")


if __name__ == "__main__":
    main()
