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

# Review-level validation
total_reviews = review_metrics.count()
distinct_reviews = review_metrics.select("review_id", "order_id").distinct().count()

print("========== GOLD REVIEW ANALYSIS ==========")
print("Total reviews:", total_reviews)
print("Distinct review-order pairs:", distinct_reviews)
print("Duplicate review records:", total_reviews - distinct_reviews)

# Save review-level Gold table
review_metrics.write.mode("overwrite").parquet(output)

# Review score distribution
print("\nReview score distribution:")
review_metrics.groupBy("review_score").count().orderBy(
    "review_score"
).show()

# Sentiment distribution
print("\nSentiment distribution:")
review_metrics.groupBy("sentiment_category").count().show()

# Overall review KPIs
print("\nOverall review KPIs:")
review_metrics.agg(
    F.round(F.avg("review_score"), 2).alias("average_review_score"),
    F.countDistinct("review_id", "order_id").alias("total_review_order_pairs"),
    F.sum(
        F.when(
            F.col("review_comment_message").isNotNull() &
            (F.trim(F.col("review_comment_message")) != ""),
            1
        ).otherwise(0)
    ).alias("reviews_with_comments"),
    F.round(F.avg("review_length"), 2).alias("average_comment_length")
).show()

# Category-wise review analysis
# A review can be associated with multiple products/categories.
review_category = (
    reviews
    .join(
        items.select("order_id", "product_id"),
        "order_id",
        "inner"
    )
    .join(
        products.select("product_id", "product_category_name"),
        "product_id",
        "left"
    )
    .join(
        categories,
        "product_category_name",
        "left"
    )
)

print("\nCategory-wise review performance:")
review_category.groupBy(
    "product_category_name_english"
).agg(
    F.round(F.avg("review_score"), 2).alias("average_review_score"),
    F.countDistinct("review_id", "order_id").alias("total_review_order_pairs"),
    F.countDistinct("product_id").alias("unique_products")
).orderBy(
    F.desc("average_review_score")
).show(30, truncate=False)

# Lowest-rated product categories
print("\nLowest-rated product categories:")
review_category.groupBy(
    "product_category_name_english"
).agg(
    F.round(F.avg("review_score"), 2).alias("average_review_score"),
    F.countDistinct("review_id", "order_id").alias("total_review_order_pairs"),
    F.countDistinct("product_id").alias("unique_products")
).filter(
    F.col("total_review_order_pairs") >= 10
).orderBy(
    F.asc("average_review_score")
).show(10, truncate=False)

print("\nGold output:", output)
print("Gold review analysis completed successfully!")

spark.stop()

