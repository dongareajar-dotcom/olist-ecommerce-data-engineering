import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE, GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Olist-Gold-Review-Analysis"
).getOrCreate()

base = SILVER_BASE
output = f"{GOLD_BASE}/review_analysis"

# Read Silver datasets
reviews = spark.read.parquet(f"{base}/order_reviews")
orders = spark.read.parquet(f"{base}/orders")
items = spark.read.parquet(f"{base}/order_items")
products = spark.read.parquet(f"{base}/products")
categories = spark.read.parquet(f"{base}/category_translation")

# Review-level analysis
review_metrics = (
    reviews
    .withColumn(
        "sentiment_category",
        F.when(F.col("review_score") >= 4, "Positive")
         .when(F.col("review_score") == 3, "Neutral")
         .otherwise("Negative")
    )
    .withColumn(
        "review_length",
        F.length(F.coalesce(F.col("review_comment_message"), F.lit("")))
    )
)

# Add order information
review_metrics = review_metrics.join(
    orders.select("order_id", "customer_id", "order_status"),
    "order_id",
    "left"
)

# Save review-level Gold table
review_metrics.write.mode("overwrite").parquet(output)

# Overall review report
print("========== GOLD REVIEW ANALYSIS ==========")

print("Total reviews:", review_metrics.count())

print("Review score distribution:")
review_metrics.groupBy("review_score").count().orderBy(
    "review_score"
).show()

print("Sentiment distribution:")
review_metrics.groupBy("sentiment_category").count().show()

print("Overall review KPIs:")
review_metrics.agg(
    F.round(F.avg("review_score"), 2).alias("average_review_score"),
    F.count("*").alias("total_reviews"),
    F.sum(
        F.when(F.col("review_comment_message").isNotNull(), 1).otherwise(0)
    ).alias("reviews_with_comments"),
    F.round(F.avg("review_length"), 2).alias("average_comment_length")
).show()

# Category-wise review analysis
review_category = (
    reviews
    .join(items.select("order_id", "product_id"), "order_id", "inner")
    .join(products.select("product_id", "product_category_name"), "product_id", "left")
    .join(categories, "product_category_name", "left")
)

print("Category-wise review performance:")
review_category.groupBy(
    "product_category_name_english"
).agg(
    F.round(F.avg("review_score"), 2).alias("average_review_score"),
    F.countDistinct("review_id").alias("total_reviews")
).orderBy(
    F.desc("average_review_score")
).show(30, truncate=False)

# Lowest-rated product categories
print("Lowest-rated product categories:")
review_category.groupBy(
    "product_category_name_english"
).agg(
    F.round(F.avg("review_score"), 2).alias("average_review_score"),
    F.countDistinct("review_id").alias("total_reviews")
).filter(
    F.col("total_reviews") >= 10
).orderBy(
    F.asc("average_review_score")
).show(10, truncate=False)

print("Gold output:", output)
print("Gold review analysis completed successfully!")

spark.stop()
