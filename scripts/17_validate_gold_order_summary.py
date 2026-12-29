import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Validate-Gold-Order-Summary").getOrCreate()

path = f"{GOLD_BASE}/order_summary"
df = spark.read.parquet(path)

print("========== GOLD ORDER SUMMARY VALIDATION ==========")
print("Total records:", df.count())
print("Distinct orders:", df.select("order_id").distinct().count())

duplicates = (
    df.groupBy("order_id")
      .count()
      .filter(F.col("count") > 1)
      .count()
)

print("Duplicate order IDs:", duplicates)
print("Missing order IDs:", df.filter(F.col("order_id").isNull()).count())

print("\nSchema:")
df.printSchema()

print("\nDelivery status distribution:")
df.groupBy("delivery_status").count().show()

print("\nSample records:")
df.select(
    "order_id",
    "order_status",
    "total_items",
    "item_total",
    "total_payment",
    "average_review_score",
    "delivery_status"
).show(10, truncate=False)

spark.stop()
