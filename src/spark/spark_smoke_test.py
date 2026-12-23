from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum

spark = (
    SparkSession.builder
    .appName("Hybrid-Cloud-Spark-Test")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n===== SPARK ENVIRONMENT =====")
print("Spark version:", spark.version)
print("Execution mode:", spark.sparkContext.master)

transactions = [
    ("TXN001", "SUCCESS", 1500.00),
    ("TXN002", "FAILED", 500.00),
    ("TXN003", "SUCCESS", 2500.00),
    ("TXN004", "PENDING", 750.00),
    ("TXN005", "SUCCESS", 1000.00),
]

columns = ["transaction_id", "status", "amount"]

df = spark.createDataFrame(transactions, columns)

print("\n===== TRANSACTION DATA =====")
df.show()

print("\n===== TRANSACTION STATUS SUMMARY =====")
summary = (
    df.groupBy("status")
    .count()
    .orderBy("status")
)

summary.show()

print("\n===== TOTAL TRANSACTION AMOUNT =====")
df.select(spark_sum("amount").alias("total_amount")).show()

print("\nSPARK TEST COMPLETED SUCCESSFULLY")

spark.stop()
