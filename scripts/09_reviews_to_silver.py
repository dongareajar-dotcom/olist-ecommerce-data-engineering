
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import RAW_BASE, SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

spark = (
    SparkSession.builder
    .appName("Olist-Reviews-Bronze-to-Silver")
    .getOrCreate()
)

input_path = f"{RAW_BASE}/order_reviews/olist_order_reviews_dataset.csv"
output_path = f"{SILVER_BASE}/order_reviews"

schema = StructType([
    StructField("review_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("review_score", IntegerType(), True),
    StructField("review_comment_title", StringType(), True),
    StructField("review_comment_message", StringType(), True),
    StructField("review_creation_date", StringType(), True),
    StructField("review_answer_timestamp", StringType(), True)
])

print("Reading Bronze reviews data from:", input_path)

df = (
    spark.read
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .option("quote", '"')
    .option("escape", '"')
    .schema(schema)
    .csv(input_path)
    .cache()
)

input_count = df.count()

for column in [
    "review_id",
    "order_id",
    "review_comment_title",
    "review_comment_message"
]:
    df = df.withColumn(column, F.trim(F.col(column)))

valid_df = df.filter(
    F.col("review_id").isNotNull() &
    (F.col("review_id") != "") &
    F.col("order_id").isNotNull() &
    (F.col("order_id") != "") &
    F.col("review_score").between(1, 5)
)

valid_count = valid_df.count()
invalid_count = input_count - valid_count

deduplicated_df = valid_df.dropDuplicates(
    ["review_id", "order_id"]
)

silver_df = (
    deduplicated_df
    .withColumn(
        "review_creation_date",
        F.to_timestamp("review_creation_date")
    )
    .withColumn(
        "review_answer_timestamp",
        F.to_timestamp("review_answer_timestamp")
    )
)

output_count = silver_df.count()

invalid_creation_dates = silver_df.filter(
    F.col("review_creation_date").isNull()
).count()

invalid_answer_dates = silver_df.filter(
    F.col("review_answer_timestamp").isNull()
).count()

print("========== REVIEWS DATA QUALITY REPORT ==========")
print("Bronze records:", input_count)
print("Invalid records removed:", invalid_count)
print("Duplicate records removed:", valid_count - output_count)
print("Silver records:", output_count)
print("Null/invalid creation timestamps:", invalid_creation_dates)
print("Null/invalid answer timestamps:", invalid_answer_dates)

print("Writing Silver reviews data to:", output_path)

(
    silver_df.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Silver output:", output_path)
print("Reviews Silver transformation completed successfully!")

df.unpersist()
spark.stop()
