
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Olist-Silver-Order-Items")
    .getOrCreate()
)

path = f"{SILVER_BASE}/order_items"
df = spark.read.parquet(path)

print("========== ORDER ITEMS SILVER VALIDATION ==========")

total_count = df.count()
print("Silver order items count:", total_count)

print("\nSchema:")
df.printSchema()

print("\nSample records:")
df.show(10, truncate=False)

duplicate_count = (
    df.groupBy("order_id", "order_item_id")
      .count()
      .filter(F.col("count") > 1)
      .count()
)

print("\nDuplicate composite keys:", duplicate_count)

null_key_count = df.filter(
    F.col("order_id").isNull() |
    F.col("order_item_id").isNull()
).count()

print("Null key records:", null_key_count)

invalid_price_count = df.filter(
    F.col("price").isNull() | (F.col("price") < 0)
).count()

invalid_freight_count = df.filter(
    F.col("freight_value").isNull() | (F.col("freight_value") < 0)
).count()

print("Invalid price records:", invalid_price_count)
print("Invalid freight records:", invalid_freight_count)

print("\nOrder Items Silver validation completed!")

spark.stop()
