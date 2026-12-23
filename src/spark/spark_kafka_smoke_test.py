from pyspark.sql import SparkSession
from pyspark.sql.functions import col

KAFKA_PACKAGE = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"
)

spark = (
    SparkSession.builder
    .appName("Hybrid-Cloud-Spark-Kafka-Test")
    .master("local[2]")
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n===== SPARK KAFKA CONFIGURATION =====")
print("Spark version:", spark.version)
print("Kafka broker: localhost:9092")
print("Kafka topic: airflow_transactions")

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "airflow_transactions")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "5")
    .option("kafka.group.id", "spark-phase8-smoke-test")
    .load()
)

transactions = kafka_stream.select(
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp"),
    col("key").cast("string").alias("message_key"),
    col("value").cast("string").alias("transaction_json"),
)

query = (
    transactions.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print("\nSPARK KAFKA READ TEST COMPLETED")
spark.stop()
