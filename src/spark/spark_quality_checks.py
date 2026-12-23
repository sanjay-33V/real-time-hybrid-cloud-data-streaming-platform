import json
import math
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when
from pyspark.sql.functions import sum as spark_sum

PROJECT_ROOT = Path("/home/sanju/real-time-hybrid-cloud-data-streaming-platform")

SILVER_PATH = PROJECT_ROOT / "data/spark/silver/clean_transactions"
GOLD_PATH = PROJECT_ROOT / "data/spark/gold"
REPORT_PATH = PROJECT_ROOT / "data/spark/quality/quality_report.json"

spark = (
    SparkSession.builder
    .appName("Hybrid-Cloud-Spark-Quality-Checks")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

checks = []

def record_check(name, passed, details):
    checks.append({
        "check": name,
        "status": "PASS" if passed else "FAIL",
        "details": details,
    })
    print(f"[{'PASS' if passed else 'FAIL'}] {name}: {details}")

def close(a, b):
    return math.isclose(float(a or 0), float(b or 0), rel_tol=1e-9, abs_tol=0.01)

try:
    print("\n========== SPARK DATA QUALITY CHECKS ==========")

    silver = spark.read.parquet(str(SILVER_PATH))
    daily = spark.read.parquet(str(GOLD_PATH / "daily_summary"))
    payment = spark.read.parquet(str(GOLD_PATH / "payment_method_summary"))
    status = spark.read.parquet(str(GOLD_PATH / "transaction_status_summary"))

    silver_count = silver.count()

    # 1. Required fields
    required_fields = [
        "event_id", "transaction_id", "amount", "currency",
        "event_timestamp", "status", "payment_method",
    ]

    null_conditions = [
        when(col(field).isNull(), 1).otherwise(0)
        for field in required_fields
    ]

    null_row = silver.select(
        *[
            spark_sum(condition).alias(field)
            for field, condition in zip(required_fields, null_conditions)
        ]
    ).first()

    null_counts = {
        field: int(null_row[field] or 0)
        for field in required_fields
    }

    record_check(
        "Required fields have no nulls",
        all(value == 0 for value in null_counts.values()),
        null_counts,
    )

    # 2. Unique event IDs
    distinct_events = silver.select("event_id").distinct().count()
    duplicate_count = silver_count - distinct_events

    record_check(
        "Event IDs are unique",
        duplicate_count == 0,
        {"records": silver_count, "unique_event_ids": distinct_events,
         "duplicates": duplicate_count},
    )

    # 3. Positive amounts and INR currency
    invalid_amounts = silver.filter(
        col("amount").isNull() | (col("amount") <= 0)
    ).count()

    invalid_currency = silver.filter(
        col("currency") != "INR"
    ).count()

    record_check(
        "Amounts are positive",
        invalid_amounts == 0,
        {"invalid_amount_records": invalid_amounts},
    )

    record_check(
        "Currency is INR",
        invalid_currency == 0,
        {"invalid_currency_records": invalid_currency},
    )

    # 4. Allowed transaction statuses
    invalid_statuses = silver.filter(
        ~col("status").isin("SUCCESS", "FAILED", "PENDING")
    ).count()

    record_check(
        "Transaction statuses are valid",
        invalid_statuses == 0,
        {"invalid_status_records": invalid_statuses},
    )

    # 5. Silver-to-Gold record reconciliation
    daily_totals = daily.agg(
        spark_sum("total_transactions").alias("records"),
        spark_sum("gross_amount").alias("gross"),
        spark_sum("successful_revenue").alias("revenue"),
    ).first()

    payment_totals = payment.agg(
        spark_sum("total_transactions").alias("records"),
        spark_sum("total_amount").alias("gross"),
        spark_sum("successful_revenue").alias("revenue"),
    ).first()

    status_totals = status.agg(
        spark_sum("total_transactions").alias("records"),
        spark_sum("total_amount").alias("gross"),
    ).first()

    daily_records = int(daily_totals["records"] or 0)
    payment_records = int(payment_totals["records"] or 0)
    status_records = int(status_totals["records"] or 0)

    record_check(
        "Silver and Gold record counts reconcile",
        silver_count == daily_records == payment_records == status_records,
        {
            "silver": silver_count,
            "daily_gold": daily_records,
            "payment_gold": payment_records,
            "status_gold": status_records,
        },
    )

    # 6. Gross amount reconciliation
    silver_gross = silver.agg(spark_sum("amount").alias("total")).first()["total"]

    gross_values = {
        "silver": float(silver_gross or 0),
        "daily_gold": float(daily_totals["gross"] or 0),
        "payment_gold": float(payment_totals["gross"] or 0),
        "status_gold": float(status_totals["gross"] or 0),
    }

    gross_pass = all(
        close(value, gross_values["silver"])
        for value in gross_values.values()
    )

    record_check(
        "Gross amount reconciles across Silver and Gold",
        gross_pass,
        gross_values,
    )

    # 7. Successful revenue reconciliation
    silver_revenue = silver.filter(
        col("status") == "SUCCESS"
    ).agg(spark_sum("amount").alias("total")).first()["total"]

    revenue_values = {
        "silver_success": float(silver_revenue or 0),
        "daily_gold": float(daily_totals["revenue"] or 0),
        "payment_gold": float(payment_totals["revenue"] or 0),
    }

    revenue_pass = all(
        close(value, revenue_values["silver_success"])
        for value in revenue_values.values()
    )

    record_check(
        "Successful revenue reconciles",
        revenue_pass,
        revenue_values,
    )

    # 8. Gold status summary matches Silver
    silver_status = {
        row["status"]: int(row["total"])
        for row in silver.groupBy("status").agg(
            count("*").alias("total")
        ).collect()
    }

    gold_status = {
        row["status"]: int(row["total_transactions"])
        for row in status.select("status", "total_transactions").collect()
    }

    record_check(
        "Gold status counts match Silver",
        silver_status == gold_status,
        {"silver": silver_status, "gold": gold_status},
    )

    failed_checks = [item for item in checks if item["status"] == "FAIL"]
    overall_status = "PASS" if not failed_checks else "FAIL"

    report = {
        "checked_at_utc": datetime.now(UTC).isoformat(),
        "overall_status": overall_status,
        "silver_records": silver_count,
        "checks_passed": len(checks) - len(failed_checks),
        "checks_failed": len(failed_checks),
        "checks": checks,
    }

    REPORT_PATH.write_text(json.dumps(report, indent=2))

    print("\n========== QUALITY CHECK SUMMARY ==========")
    print("Overall status:", overall_status)
    print("Checks passed:", report["checks_passed"])
    print("Checks failed:", report["checks_failed"])
    print("Report saved:", REPORT_PATH)

    if failed_checks:
        raise SystemExit("Data quality checks failed. Review the report.")

finally:
    spark.stop()
