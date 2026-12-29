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

print("Silver order items count:", df.count())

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

print("Duplicate composite keys:", duplicate_count)

print("\nNull key records:")
df.filter(
    F.col("order_id").isNull() |
    F.col("order_item_id").isNull()
).count()

spark.stop()
