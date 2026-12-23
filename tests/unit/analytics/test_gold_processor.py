import json

from src.analytics.gold_processor import (
    aggregate_gold,
    process_silver_to_gold,
)


def sample_records():
    return [
        {
            "event_timestamp": "2026-12-21T10:00:00Z",
            "amount": 100.10,
            "status": "SUCCESS",
            "payment_method": "CARD",
        },
        {
            "event_timestamp": "2026-12-21T11:00:00Z",
            "amount": 50.25,
            "status": "FAILED",
            "payment_method": "UPI",
        },
        {
            "event_timestamp": "2026-12-21T12:00:00Z",
            "amount": 25.00,
            "status": "PENDING",
            "payment_method": "CARD",
        },
        {
            "event_timestamp": "2026-12-21T13:00:00Z",
            "amount": 10.15,
            "status": "SUCCESS",
            "payment_method": "UPI",
        },
    ]


def test_daily_transaction_aggregation():
    result = aggregate_gold(sample_records())
    daily = result["daily_summary"]["2026-12-21"]

    assert daily["total_transactions"] == 4
    assert daily["successful_transactions"] == 2
    assert daily["failed_transactions"] == 1
    assert daily["pending_transactions"] == 1
    assert daily["gross_amount"] == 185.50
    assert daily["successful_revenue"] == 110.25


def test_payment_method_aggregation():
    result = aggregate_gold(sample_records())
    payments = result["payment_method_summary"]

    assert payments["CARD"]["transaction_count"] == 2
    assert payments["CARD"]["total_amount"] == 125.10

    assert payments["UPI"]["transaction_count"] == 2
    assert payments["UPI"]["total_amount"] == 60.40


def test_transaction_status_aggregation():
    result = aggregate_gold(sample_records())
    statuses = result["transaction_status_summary"]

    assert statuses["SUCCESS"]["transaction_count"] == 2
    assert statuses["FAILED"]["transaction_count"] == 1
    assert statuses["PENDING"]["transaction_count"] == 1


def test_empty_input():
    result = aggregate_gold([])

    assert result == {
        "daily_summary": {},
        "payment_method_summary": {},
        "transaction_status_summary": {},
    }


def test_gold_files_are_generated(tmp_path):
    silver_file = tmp_path / "silver.jsonl"
    gold_directory = tmp_path / "gold"

    records = sample_records()

    silver_file.write_text(
        "".join(json.dumps(record) + "\n" for record in records),
        encoding="utf-8",
    )

    result = process_silver_to_gold(silver_file, gold_directory)

    for name in (
        "daily_summary",
        "payment_method_summary",
        "transaction_status_summary",
    ):
        output_file = gold_directory / f"{name}.json"

        assert output_file.exists()
        assert json.loads(output_file.read_text(encoding="utf-8")) == result[name]
