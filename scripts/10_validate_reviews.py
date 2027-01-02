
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

total_count = df.count()

duplicate_count = (
    df.groupBy("review_id", "order_id")
      .count()
      .filter(F.col("count") > 1)
      .count()
)

null_key_count = df.filter(
    F.col("review_id").isNull() |
    (F.trim(F.col("review_id")) == "") |
    F.col("order_id").isNull() |
    (F.trim(F.col("order_id")) == "")
).count()

invalid_score_count = df.filter(
    F.col("review_score").isNull() |
    (~F.col("review_score").between(1, 5))
).count()

null_creation_timestamp_count = df.filter(
    F.col("review_creation_date").isNull()
).count()

null_answer_timestamp_count = df.filter(
    F.col("review_answer_timestamp").isNull()
).count()

print("========== REVIEWS SILVER VALIDATION ==========")
print("Silver review records:", total_count)
print("Duplicate composite keys:", duplicate_count)
print("Null/empty key records:", null_key_count)
print("Invalid review score records:", invalid_score_count)
print("Null creation timestamps:", null_creation_timestamp_count)
print("Null answer timestamps:", null_answer_timestamp_count)

print("\nSchema:")
df.printSchema()

print("\nSample records:")
df.show(10, truncate=False)

print("\nReview score distribution:")
df.groupBy("review_score").count().orderBy(
    "review_score"
).show()

print("\nReviews Silver validation completed!")

spark.stop()
