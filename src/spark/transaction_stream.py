from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)

PROJECT_ROOT = "/home/sanju/real-time-hybrid-cloud-data-streaming-platform"

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "airflow_transactions"

OUTPUT_PATH = f"{PROJECT_ROOT}/data/spark/silver/transactions"
CHECKPOINT_PATH = (
    f"{PROJECT_ROOT}/data/spark/checkpoints/transactions"
)

KAFKA_PACKAGE = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"
)

transaction_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("status", StringType(), True),
    StructField("source", StringType(), True),
    StructField("schema_version", StringType(), True),
    StructField("device_type", StringType(), True),
])

spark = (
    SparkSession.builder
    .appName("Hybrid-Cloud-Transaction-Streaming")
    .master("local[2]")
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Starting Spark transaction streaming...")
print("Kafka:", KAFKA_BOOTSTRAP_SERVERS)
print("Topic:", KAFKA_TOPIC)
print("Output:", OUTPUT_PATH)

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_stream = (
    kafka_stream
    .select(
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        from_json(
            col("value").cast("string"),
            transaction_schema
        ).alias("transaction")
    )
    .select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "transaction.*"
    )
    .withColumn("processed_at", current_timestamp())
)

valid_transactions = parsed_stream.filter(
    col("event_id").isNotNull()
    & col("transaction_id").isNotNull()
    & col("customer_id").isNotNull()
    & col("amount").isNotNull()
    & (col("amount") > 0)
    & (col("currency") == "INR")
    & col("event_timestamp").isNotNull()
    & col("schema_version").isin("1.0", "2.0")
    & col("status").isin("SUCCESS", "FAILED", "PENDING")
)

query = (
    valid_transactions.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", OUTPUT_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="5 seconds")
    .start()
)

print("Spark streaming query is running.")
print("Press CTRL+C to stop.")

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("Stopping Spark streaming query...")
    query.stop()
finally:
    spark.stop()
