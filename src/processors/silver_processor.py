from pathlib import Path

from src.storage.data_lake import (
    get_layer_path,
    read_jsonl,
    write_gold_json,
    write_jsonl,
)
from src.transformations.transaction_transformer import transform_transaction
from src.validation.transaction_validator import validate_transaction
from src.validation.data_quality import build_quality_report


def process_bronze_to_silver(
    bronze_file: str | Path,
    silver_file: str | Path,
    rejected_file: str | Path,
    quality_report_file: str | Path | None = None,
) -> dict:
    """Validate, transform, deduplicate and report Bronze records."""

    bronze_records = read_jsonl(bronze_file)

    valid_records = []
    rejected_records = []
    seen_event_ids = set()
    duplicate_count = 0

    for record in bronze_records:
        try:
            validate_transaction(record)

            event_id = record.get("event_id")

            if not isinstance(event_id, str) or not event_id.strip():
                raise ValueError("Invalid event_id")

            for field in ("merchant", "transaction_type", "payment_method"):
                if not isinstance(record[field], str) or not record[field].strip():
                    raise ValueError(f"Invalid {field}")

            if event_id in seen_event_ids:
                duplicate_count += 1
                continue

            transformed = transform_transaction(record)
            valid_records.append(transformed)
            seen_event_ids.add(event_id)

        except (ValueError, TypeError, KeyError, AttributeError) as error:
            rejected_records.append({
                "record": record,
                "rejection_reason": str(error),
            })

    # Replace only this batch's output files; do not append old records.
    write_jsonl(valid_records, silver_file, append=False)
    write_jsonl(rejected_records, rejected_file, append=False)

    quality_report = build_quality_report(
        total_records=len(bronze_records),
        valid_records=len(valid_records),
        rejected_records=len(rejected_records),
        duplicate_records=duplicate_count,
        minimum_valid_rate=80.0,
    )

    if quality_report_file is not None:
        write_gold_json(quality_report, quality_report_file)

    summary = {
        "bronze_records": len(bronze_records),
        "silver_records": len(valid_records),
        "rejected_records": len(rejected_records),
        "duplicate_records": duplicate_count,
        "quality_report": quality_report,
    }

    print("Silver processing completed")
    for key, value in summary.items():
        print(f"{key}: {value}")

    if quality_report_file is not None:
        print(f"Quality report: {quality_report_file}")

    return summary


def main() -> None:
    bronze_file = get_layer_path("bronze", "phase5_verification.jsonl")
    silver_file = get_layer_path("silver", "transactions.jsonl")
    rejected_file = get_layer_path("silver", "rejected_transactions.jsonl")
    quality_file = Path("data/quality/manual_verification.json")

    summary = process_bronze_to_silver(
        bronze_file,
        silver_file,
        rejected_file,
        quality_file,
    )

    summary_file = get_layer_path("silver", "processing_summary.json")
    write_gold_json(summary, summary_file)


if __name__ == "__main__":
    main()
