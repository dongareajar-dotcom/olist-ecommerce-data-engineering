import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Validate-Olist-Products-Silver").getOrCreate()

path = f"{SILVER_BASE}/products"
df = spark.read.parquet(path)

print("========== PRODUCTS SILVER VALIDATION ==========")
print("Total records:", df.count())
print("Duplicate product IDs:", df.groupBy("product_id").count().filter(F.col("count") > 1).count())
print("Missing product IDs:", df.filter(F.col("product_id").isNull() | (F.trim("product_id") == "")).count())

print("\nSchema:")
df.printSchema()

print("\nSample records:")
df.show(5, truncate=False)

print("\nMissing values by column:")
df.select([
    F.sum(F.col(c).isNull().cast("int")).alias(c)
    for c in df.columns
]).show()

spark.stop()
