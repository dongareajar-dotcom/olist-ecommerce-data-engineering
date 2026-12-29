import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Olist-Silver-Customers-Validation")
    .getOrCreate()
)

path = f"{SILVER_BASE}/customers"

print("Reading Silver customers data from:", path)

df = spark.read.parquet(path)

print("Silver customer row count:", df.count())
print("Silver customer schema:")
df.printSchema()

print("Sample records:")
df.show(5, truncate=False)

spark.stop()
