import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE, GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Olist-Gold-Order-Summary")
    .getOrCreate()
)

base = SILVER_BASE
output = f"{GOLD_BASE}/order_summary"

print("Reading Silver datasets...")

orders = spark.read.parquet(f"{base}/orders")
customers = spark.read.parquet(f"{base}/customers")
items = spark.read.parquet(f"{base}/order_items")
payments = spark.read.parquet(f"{base}/order_payments")
reviews = spark.read.parquet(f"{base}/order_reviews")

# Aggregate order items to one row per order
item_agg = (
    items.groupBy("order_id")
    .agg(
        F.count("*").alias("total_items"),
        F.countDistinct("product_id").alias("unique_products"),
        F.countDistinct("seller_id").alias("unique_sellers"),
        F.round(F.sum("price"), 2).alias("item_total"),
        F.round(F.sum("freight_value"), 2).alias("freight_total")
    )
)

# Aggregate payments to one row per order
payment_agg = (
    payments.groupBy("order_id")
    .agg(
        F.count("*").alias("payment_count"),
        F.round(F.sum("payment_value"), 2).alias("total_payment"),
        F.round(F.avg("payment_value"), 2).alias("average_payment")
    )
)

# Aggregate reviews to one row per order
review_agg = (
    reviews.groupBy("order_id")
    .agg(
        F.count("*").alias("review_count"),
        F.round(F.avg("review_score"), 2).alias("average_review_score")
    )
)

print("Joining aggregated datasets...")

gold = (
    orders
    .join(customers, "customer_id", "left")
    .join(item_agg, "order_id", "left")
    .join(payment_agg, "order_id", "left")
    .join(review_agg, "order_id", "left")
    .withColumn(
        "order_year_month",
        F.date_format("order_purchase_timestamp", "yyyy-MM")
    )
    .withColumn(
        "delivery_days",
        F.round(
            F.col("order_delivered_customer_date").cast("long") / 86400
            - F.col("order_purchase_timestamp").cast("long") / 86400,
            2
        )
    )
    .withColumn(
        "estimated_delivery_days",
        F.round(
            F.col("order_estimated_delivery_date").cast("long") / 86400
            - F.col("order_purchase_timestamp").cast("long") / 86400,
            2
        )
    )
    .withColumn(
        "delivery_status",
        F.when(F.col("order_delivered_customer_date").isNull(), "Not Delivered")
         .when(
             F.col("order_delivered_customer_date") >
             F.col("order_estimated_delivery_date"),
             "Late"
         )
         .otherwise("On Time")
    )
)

print("========== GOLD ORDER SUMMARY REPORT ==========")

print("Orders in Silver:", orders.count())
print("Gold records:", gold.count())
print("Duplicate order IDs:",
      gold.groupBy("order_id").count()
      .filter(F.col("count") > 1).count())

print("Gold sample:")
gold.select(
    "order_id",
    "customer_id",
    "order_status",
    "total_items",
    "item_total",
    "freight_total",
    "total_payment",
    "average_review_score",
    "delivery_status"
).show(10, truncate=False)

print("Writing Gold order summary...")

(
    gold.write
    .mode("overwrite")
    .parquet(output)
)

print("Gold output:", output)
print("Gold Order Summary completed successfully!")

spark.stop()
