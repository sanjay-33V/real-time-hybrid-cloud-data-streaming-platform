def build_quality_report(
    total_records: int,
    valid_records: int,
    rejected_records: int,
    duplicate_records: int,
    minimum_valid_rate: float = 80.0,
) -> dict:
    """Build a batch-level data quality report."""

    if total_records < 0:
        raise ValueError("Total records cannot be negative")

    if valid_records < 0 or rejected_records < 0 or duplicate_records < 0:
        raise ValueError("Record counts cannot be negative")

    accounted_records = valid_records + rejected_records + duplicate_records

    if accounted_records != total_records:
        raise ValueError(
            "Record counts do not match: "
            f"total={total_records}, accounted={accounted_records}"
        )

    valid_rate = (
        round(valid_records / total_records * 100, 2)
        if total_records
        else 0.0
    )

    rules = [
        {
            "rule": "non_empty_batch",
            "passed": total_records > 0,
            "details": f"Received {total_records} records",
        },
        {
            "rule": "minimum_valid_record_rate",
            "passed": valid_rate >= minimum_valid_rate,
            "actual_percent": valid_rate,
            "minimum_percent": minimum_valid_rate,
        },
        {
            "rule": "no_duplicate_event_ids",
            "passed": duplicate_records == 0,
            "duplicate_records": duplicate_records,
        },
    ]

    passed_rules = sum(rule["passed"] for rule in rules)

    return {
        "status": "PASS" if all(rule["passed"] for rule in rules) else "FAIL",
        "total_records": total_records,
        "valid_records": valid_records,
        "rejected_records": rejected_records,
        "duplicate_records": duplicate_records,
        "valid_record_rate_percent": valid_rate,
        "minimum_valid_record_rate_percent": minimum_valid_rate,
        "quality_rules_passed": passed_rules,
        "quality_rules_total": len(rules),
        "rules": rules,
    }
