import argparse
import json
import math
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    current_timestamp,
    to_date,
    to_timestamp,
    when,
)
from pyspark.sql.functions import round as spark_round
from pyspark.sql.functions import sum as spark_sum

PROJECT_ROOT = Path(
    "/home/sanju/real-time-hybrid-cloud-data-streaming-platform"
)


def close(a, b):
    return math.isclose(
        float(a or 0),
        float(b or 0),
        rel_tol=1e-9,
        abs_tol=0.01,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-key", required=True)
    parser.add_argument("--input", required=True)
    args = parser.parse_args()

    run_key = args.run_key

    if not run_key.isalnum():
        raise ValueError("Invalid run key")

    input_path = Path(args.input).resolve()
    expected_input = (
        PROJECT_ROOT / "data" / "silver" /
        f"airflow_{run_key}.jsonl"
    ).resolve()

    if input_path != expected_input:
        raise ValueError("Input path does not match the Airflow run key")

    if not input_path.is_file():
        raise FileNotFoundError(input_path)

    output_root = (
        PROJECT_ROOT / "data" / "spark" / "airflow_runs" / run_key
    )

    silver_path = output_root / "silver" / "clean_transactions"
    gold_root = output_root / "gold"
    quality_path = output_root / "quality" / "quality_report.json"

    output_root.mkdir(parents=True, exist_ok=True)
    quality_path.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName(f"Airflow-Spark-Validation-{run_key}")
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
        print(
            f"[{'PASS' if passed else 'FAIL'}] {name}: {details}"
        )

    try:
        print(f"Spark job started for Airflow run: {run_key}")
        print(f"Input: {input_path}")

        source = spark.read.json(str(input_path))

        source_count = source.count()
        print("Airflow Silver input records:", source_count)

        required_fields = [
            "event_id",
            "transaction_id",
            "amount",
            "currency",
            "event_timestamp",
            "status",
            "payment_method",
        ]

        missing_fields = [
            field for field in required_fields
            if field not in source.columns
        ]

        if missing_fields:
            raise ValueError(
                f"Missing required Silver fields: {missing_fields}"
            )

        cleaned = (
            source
            .withColumn("amount", col("amount").cast("double"))
            .withColumn("status", col("status").cast("string"))
            .withColumn(
                "payment_method",
                col("payment_method").cast("string"),
            )
            .withColumn(
                "event_timestamp_parsed",
                to_timestamp(col("event_timestamp")),
            )
        )

        valid = cleaned.filter(
            col("event_id").isNotNull()
            & col("transaction_id").isNotNull()
            & col("amount").isNotNull()
            & (col("amount") > 0)
            & (col("currency") == "INR")
            & col("event_timestamp_parsed").isNotNull()
            & col("status").isin("SUCCESS", "FAILED", "PENDING")
            & col("payment_method").isNotNull()
        )

        transformed = (
            valid
            .dropDuplicates(["event_id"])
            .withColumn(
                "transaction_date",
                to_date(col("event_timestamp_parsed")),
            )
            .withColumn(
                "successful_revenue",
                when(col("status") == "SUCCESS", col("amount"))
                .otherwise(0.0),
            )
            .withColumn("transformed_at", current_timestamp())
        )

        transformed.write.mode("overwrite").parquet(str(silver_path))

        silver = spark.read.parquet(str(silver_path))
        silver_count = silver.count()

        print("Spark clean Silver records:", silver_count)

        daily = (
            silver
            .groupBy("transaction_date")
            .agg(
                count("*").alias("total_transactions"),
                spark_sum(
                    when(col("status") == "SUCCESS", 1).otherwise(0)
                ).alias("successful_transactions"),
                spark_sum(
                    when(col("status") == "FAILED", 1).otherwise(0)
                ).alias("failed_transactions"),
                spark_sum(
                    when(col("status") == "PENDING", 1).otherwise(0)
                ).alias("pending_transactions"),
                spark_round(spark_sum("amount"), 2).alias("gross_amount"),
                spark_round(
                    spark_sum("successful_revenue"), 2
                ).alias("successful_revenue"),
            )
        )

        payment = (
            silver
            .groupBy("payment_method")
            .agg(
                count("*").alias("total_transactions"),
                spark_round(
                    spark_sum("amount"), 2
                ).alias("total_amount"),
                spark_round(
                    spark_sum("successful_revenue"), 2
                ).alias("successful_revenue"),
            )
        )

        status = (
            silver
            .groupBy("status")
            .agg(
                count("*").alias("total_transactions"),
                spark_round(
                    spark_sum("amount"), 2
                ).alias("total_amount"),
            )
        )

        daily.write.mode("overwrite").parquet(
            str(gold_root / "daily_summary")
        )
        payment.write.mode("overwrite").parquet(
            str(gold_root / "payment_method_summary")
        )
        status.write.mode("overwrite").parquet(
            str(gold_root / "transaction_status_summary")
        )

        daily = spark.read.parquet(str(gold_root / "daily_summary"))
        payment = spark.read.parquet(
            str(gold_root / "payment_method_summary")
        )
        status = spark.read.parquet(
            str(gold_root / "transaction_status_summary")
        )

        # 1. Required fields
        null_counts = {}
        for field in required_fields:
            null_counts[field] = silver.filter(
                col(field).isNull()
            ).count()

        record_check(
            "Required fields have no nulls",
            all(value == 0 for value in null_counts.values()),
            null_counts,
        )

        # 2. Unique event IDs
        distinct_events = silver.select("event_id").distinct().count()
        duplicates = silver_count - distinct_events

        record_check(
            "Event IDs are unique",
            duplicates == 0,
            {
                "records": silver_count,
                "unique_event_ids": distinct_events,
                "duplicates": duplicates,
            },
        )

        # 3. Positive amounts
        invalid_amounts = silver.filter(
            col("amount").isNull() | (col("amount") <= 0)
        ).count()

        record_check(
            "Amounts are positive",
            invalid_amounts == 0,
            {"invalid_amount_records": invalid_amounts},
        )

        # 4. Currency
        invalid_currency = silver.filter(
            col("currency") != "INR"
        ).count()

        record_check(
            "Currency is INR",
            invalid_currency == 0,
            {"invalid_currency_records": invalid_currency},
        )

        # 5. Status
        invalid_statuses = silver.filter(
            ~col("status").isin("SUCCESS", "FAILED", "PENDING")
        ).count()

        record_check(
            "Transaction statuses are valid",
            invalid_statuses == 0,
            {"invalid_status_records": invalid_statuses},
        )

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

        # 6. Record counts
        counts = {
            "silver": silver_count,
            "daily_gold": int(daily_totals["records"] or 0),
            "payment_gold": int(payment_totals["records"] or 0),
            "status_gold": int(status_totals["records"] or 0),
        }

        record_check(
            "Silver and Gold record counts reconcile",
            len(set(counts.values())) == 1,
            counts,
        )

        # 7. Gross amount
        silver_gross = silver.agg(
            spark_sum("amount").alias("total")
        ).first()["total"]

        gross_values = {
            "silver": float(silver_gross or 0),
            "daily_gold": float(daily_totals["gross"] or 0),
            "payment_gold": float(payment_totals["gross"] or 0),
            "status_gold": float(status_totals["gross"] or 0),
        }

        record_check(
            "Gross amount reconciles",
            all(
                close(value, gross_values["silver"])
                for value in gross_values.values()
            ),
            gross_values,
        )

        # 8. Successful revenue
        silver_revenue = silver.filter(
            col("status") == "SUCCESS"
        ).agg(spark_sum("amount").alias("total")).first()["total"]

        revenue_values = {
            "silver_success": float(silver_revenue or 0),
            "daily_gold": float(daily_totals["revenue"] or 0),
            "payment_gold": float(payment_totals["revenue"] or 0),
        }

        record_check(
            "Successful revenue reconciles",
            all(
                close(value, revenue_values["silver_success"])
                for value in revenue_values.values()
            ),
            revenue_values,
        )

        # 9. Status counts
        silver_status = {
            row["status"]: int(row["total"])
            for row in silver.groupBy("status").agg(
                count("*").alias("total")
            ).collect()
        }

        gold_status = {
            row["status"]: int(row["total_transactions"])
            for row in status.select(
                "status", "total_transactions"
            ).collect()
        }

        record_check(
            "Gold status counts match Silver",
            silver_status == gold_status,
            {"silver": silver_status, "gold": gold_status},
        )

        failed = [
            item for item in checks
            if item["status"] == "FAIL"
        ]

        overall = "PASS" if not failed else "FAIL"

        report = {
            "run_key": run_key,
            "input_file": str(input_path),
            "checked_at_utc": datetime.now(
                UTC
            ).isoformat(),
            "overall_status": overall,
            "input_records": source_count,
            "silver_records": silver_count,
            "checks_passed": len(checks) - len(failed),
            "checks_failed": len(failed),
            "checks": checks,
            "outputs": {
                "silver": str(silver_path),
                "gold": str(gold_root),
                "quality_report": str(quality_path),
            },
        }

        quality_path.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8",
        )

        print("\n========== SPARK QUALITY SUMMARY ==========")
        print("Run key:", run_key)
        print("Overall status:", overall)
        print("Checks passed:", report["checks_passed"])
        print("Checks failed:", report["checks_failed"])
        print("Quality report:", quality_path)

        if failed:
            raise RuntimeError(
                f"Spark quality validation failed: {quality_path}"
            )

        print("SPARK AIRFLOW JOB COMPLETED SUCCESSFULLY")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
