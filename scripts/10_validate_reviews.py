import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Olist-Silver-Reviews")
    .getOrCreate()
)

path = f"{SILVER_BASE}/order_reviews"
df = spark.read.parquet(path)

print("========== REVIEWS SILVER VALIDATION ==========")
print("Silver review records:", df.count())

print("\nSchema:")
df.printSchema()

print("\nSample records:")
df.show(10, truncate=False)

duplicate_count = (
    df.groupBy("review_id", "order_id")
      .count()
      .filter(F.col("count") > 1)
      .count()
)

print("Duplicate composite keys:", duplicate_count)

print("\nReview score distribution:")
df.groupBy("review_score").count().orderBy(
    "review_score"
).show()

spark.stop()
