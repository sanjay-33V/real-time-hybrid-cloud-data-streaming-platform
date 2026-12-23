from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from src.storage.data_lake import (
    get_layer_path,
    read_jsonl,
    write_gold_json,
)


def aggregate_gold(records: list[dict]) -> dict:
    """Generate daily, payment method and transaction status summaries."""

    daily = defaultdict(
        lambda: {
            "total_transactions": 0,
            "successful_transactions": 0,
            "failed_transactions": 0,
            "pending_transactions": 0,
            "gross_amount": Decimal("0.00"),
            "successful_revenue": Decimal("0.00"),
        }
    )

    payment_methods = defaultdict(
        lambda: {
            "transaction_count": 0,
            "total_amount": Decimal("0.00"),
        }
    )

    statuses = defaultdict(
        lambda: {
            "transaction_count": 0,
            "total_amount": Decimal("0.00"),
        }
    )

    for record in records:
        amount = Decimal(str(record["amount"]))
        status = record["status"].upper()
        payment_method = record["payment_method"]
        event_date = record["event_timestamp"][:10]

        day = daily[event_date]
        day["total_transactions"] += 1
        day["gross_amount"] += amount

        if status == "SUCCESS":
            day["successful_transactions"] += 1
            day["successful_revenue"] += amount
        elif status == "FAILED":
            day["failed_transactions"] += 1
        elif status == "PENDING":
            day["pending_transactions"] += 1

        payment = payment_methods[payment_method]
        payment["transaction_count"] += 1
        payment["total_amount"] += amount

        status_group = statuses[status]
        status_group["transaction_count"] += 1
        status_group["total_amount"] += amount

    def convert_decimals(data: dict) -> dict:
        """Convert Decimal values into JSON-compatible numeric values."""

        result = {}

        for key, value in data.items():
            if isinstance(value, Decimal):
                result[key] = float(value.quantize(Decimal("0.01")))
            else:
                result[key] = value

        return result

    return {
        "daily_summary": {
            key: convert_decimals(value)
            for key, value in sorted(daily.items())
        },
        "payment_method_summary": {
            key: convert_decimals(value)
            for key, value in sorted(payment_methods.items())
        },
        "transaction_status_summary": {
            key: convert_decimals(value)
            for key, value in sorted(statuses.items())
        },
    }


def process_silver_to_gold(
    silver_file: str | Path,
    gold_directory: str | Path,
) -> dict:
    """Aggregate Silver transactions and write Gold analytics datasets."""

    records = read_jsonl(silver_file)
    summaries = aggregate_gold(records)

    output_directory = Path(gold_directory)
    output_directory.mkdir(parents=True, exist_ok=True)

    for name, data in summaries.items():
        output_file = output_directory / f"{name}.json"
        write_gold_json(data, output_file)
        print(f"Created: {output_file}")

    print(f"\nGold processing completed: {len(records)} transactions")
    return summaries


def main() -> None:
    silver_file = get_layer_path("silver", "transactions.jsonl")
    gold_directory = get_layer_path("gold", "unused.json").parent

    process_silver_to_gold(silver_file, gold_directory)


if __name__ == "__main__":
    main()
