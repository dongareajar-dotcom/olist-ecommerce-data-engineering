import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Olist-Validate-Silver-Orders")
    .getOrCreate()
)

path = f"{SILVER_BASE}/orders"

print("Reading Silver orders data from:", path)

df = spark.read.parquet(path)

print("========== ORDERS SILVER VALIDATION ==========")
print("Silver orders row count:", df.count())

print("\nSchema:")
df.printSchema()

print("\nSample records:")
df.show(5, truncate=False)

print("\nOrder status distribution:")
df.groupBy("order_status").count().orderBy("order_status").show()

spark.stop()
