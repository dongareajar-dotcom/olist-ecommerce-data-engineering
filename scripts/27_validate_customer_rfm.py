import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import GOLD_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Validate-Customer-RFM").getOrCreate()

path = f"{GOLD_BASE}/customer_rfm"
df = spark.read.parquet(path)

total = df.count()
distinct_customers = df.select("customer_unique_id").distinct().count()

duplicate_ids = total - distinct_customers
missing_ids = df.filter(
    F.col("customer_unique_id").isNull()
).count()

invalid_recency = df.filter(
    F.col("recency_days").isNull() | (F.col("recency_days") < 0)
).count()

invalid_frequency = df.filter(
    F.col("frequency").isNull() | (F.col("frequency") <= 0)
).count()

invalid_monetary = df.filter(
    F.col("monetary").isNull() | (F.col("monetary") < 0)
).count()

print("========== CUSTOMER RFM VALIDATION ==========")
print("Total records:", total)
print("Distinct customers:", distinct_customers)
print("Duplicate customer IDs:", duplicate_ids)
print("Missing customer IDs:", missing_ids)
print("Invalid recency:", invalid_recency)
print("Invalid frequency:", invalid_frequency)
print("Invalid monetary:", invalid_monetary)

print("\nCustomer segment distribution:")
df.groupBy("customer_segment").count().orderBy("customer_segment").show()

print("\nSample records:")
df.select(
    "customer_unique_id",
    "recency_days",
    "frequency",
    "monetary",
    "customer_id_count",
    "customer_segment"
).show(10, truncate=False)

spark.stop()
