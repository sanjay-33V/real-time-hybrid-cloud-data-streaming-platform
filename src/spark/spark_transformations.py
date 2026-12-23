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

SILVER_PATH = PROJECT_ROOT / "data/spark/silver/transactions"
CLEAN_SILVER_PATH = PROJECT_ROOT / "data/spark/silver/clean_transactions"
GOLD_PATH = PROJECT_ROOT / "data/spark/gold"

spark = (
    SparkSession.builder
    .appName("Hybrid-Cloud-Spark-Transformations")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n========== SPARK TRANSFORMATION STARTED ==========")

# 1. Read Silver streaming data
df = spark.read.parquet(str(SILVER_PATH))

print("Input records:", df.count())

# 2. Standardize transaction fields
cleaned = (
    df
    .withColumn("status", col("status").cast("string"))
    .withColumn("payment_method", col("payment_method").cast("string"))
    .withColumn("amount", col("amount").cast("double"))
    .withColumn(
        "event_timestamp_parsed",
        to_timestamp(col("event_timestamp"))
    )
)

# 3. Validate records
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

# 4. Remove duplicate event IDs
deduplicated = valid.dropDuplicates(["event_id"])

# 5. Add analytics columns
transformed = (
    deduplicated
    .withColumn(
        "transaction_date",
        to_date(col("event_timestamp_parsed"))
    )
    .withColumn(
        "successful_revenue",
        when(col("status") == "SUCCESS", col("amount"))
        .otherwise(0.0)
    )
    .withColumn("transformed_at", current_timestamp())
)

# 6. Save cleaned Silver data
transformed.write.mode("overwrite").parquet(str(CLEAN_SILVER_PATH))

print("Clean Silver records:", transformed.count())

# 7. Gold: Daily transaction summary
daily_summary = (
    transformed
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

daily_summary.write.mode("overwrite").parquet(
    str(GOLD_PATH / "daily_summary")
)

# 8. Gold: Payment method summary
payment_summary = (
    transformed
    .groupBy("payment_method")
    .agg(
        count("*").alias("total_transactions"),
        spark_round(spark_sum("amount"), 2).alias("total_amount"),
        spark_round(
            spark_sum("successful_revenue"), 2
        ).alias("successful_revenue"),
    )
)

payment_summary.write.mode("overwrite").parquet(
    str(GOLD_PATH / "payment_method_summary")
)

# 9. Gold: Transaction status summary
status_summary = (
    transformed
    .groupBy("status")
    .agg(
        count("*").alias("total_transactions"),
        spark_round(spark_sum("amount"), 2).alias("total_amount"),
    )
)

status_summary.write.mode("overwrite").parquet(
    str(GOLD_PATH / "transaction_status_summary")
)

# 10. Display results
print("\n========== DAILY SUMMARY ==========")
daily_summary.show(truncate=False)

print("\n========== PAYMENT METHOD SUMMARY ==========")
payment_summary.show(truncate=False)

print("\n========== TRANSACTION STATUS SUMMARY ==========")
status_summary.show(truncate=False)

print("\n========== SPARK TRANSFORMATION COMPLETED ==========")

spark.stop()
