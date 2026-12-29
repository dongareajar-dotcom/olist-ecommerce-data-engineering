import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Olist-Silver-Payments")
    .getOrCreate()
)

path = f"{SILVER_BASE}/order_payments"

df = spark.read.parquet(path)

print("========== PAYMENTS SILVER VALIDATION ==========")
print("Silver payment records:", df.count())

print("\nSchema:")
df.printSchema()

print("\nSample records:")
df.show(10, truncate=False)

duplicate_count = (
    df.groupBy("order_id", "payment_sequential")
      .count()
      .filter(F.col("count") > 1)
      .count()
)

print("Duplicate composite keys:", duplicate_count)

print("\nPayment type distribution:")
df.groupBy("payment_type").count().orderBy(
    F.desc("count")
).show(truncate=False)

spark.stop()
