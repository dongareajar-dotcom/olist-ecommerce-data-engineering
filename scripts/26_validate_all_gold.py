import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Olist-Gold-Layer-Validation"
).getOrCreate()

base = GOLD_BASE

tables = [
    "order_summary",
    "sales_by_month",
    "product_performance",
    "customer_rfm",
    "delivery_performance",
    "seller_performance",
    "review_analysis"
]

print("=" * 70)
print("       OLIST GOLD LAYER - COMPLETE VALIDATION")
print("=" * 70)

# ------------------------------------------------------------
# 1. CHECK ALL GOLD TABLES
# ------------------------------------------------------------

for table in tables:
    print("\n" + "=" * 70)
    print("TABLE:", table)
    print("=" * 70)

    try:
        df = spark.read.parquet(f"{base}/{table}")

        print("Total records:", df.count())
        print("Total columns:", len(df.columns))
        print("Columns:", df.columns)

        print("Sample records:")
        df.show(5, truncate=False)

    except Exception as error:
        print("TABLE VALIDATION FAILED:", str(error)[:1000])


# ------------------------------------------------------------
# 2. ORDER SUMMARY VALIDATION
# ------------------------------------------------------------

print("\n========== ORDER SUMMARY VALIDATION ==========")

df = spark.read.parquet(f"{base}/order_summary")

df.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("order_id").alias("unique_orders"),
    F.sum(F.col("order_id").isNull().cast("int")).alias("null_order_ids"),
    F.round(F.sum("item_total"), 2).alias("total_item_revenue")
).show()

# ------------------------------------------------------------
# 3. MONTHLY SALES VALIDATION
# ------------------------------------------------------------

print("\n========== MONTHLY SALES VALIDATION ==========")

df = spark.read.parquet(f"{base}/sales_by_month")

df.orderBy("order_year_month").show(30, truncate=False)

# ------------------------------------------------------------
# 4. PRODUCT PERFORMANCE VALIDATION
# ------------------------------------------------------------

print("\n========== PRODUCT PERFORMANCE VALIDATION ==========")

df = spark.read.parquet(f"{base}/product_performance")

df.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("product_id").alias("unique_products"),
    F.sum("units_sold").alias("total_units_sold"),
    F.round(F.sum("total_product_revenue"), 2).alias("total_revenue")
).show()

# ------------------------------------------------------------
# 5. CUSTOMER RFM VALIDATION
# ------------------------------------------------------------

print("\n========== CUSTOMER RFM VALIDATION ==========")

df = spark.read.parquet(f"{base}/customer_rfm")

df.groupBy("customer_segment").count().show()

df.agg(
    F.count("*").alias("total_customers"),
    F.countDistinct("customer_unique_id").alias("unique_customers"),
    F.min("recency_days").alias("minimum_recency"),
    F.max("recency_days").alias("maximum_recency"),
    F.round(F.sum("monetary"), 2).alias("total_monetary")
).show()

# ------------------------------------------------------------
# 6. DELIVERY PERFORMANCE VALIDATION
# ------------------------------------------------------------

print("\n========== DELIVERY PERFORMANCE VALIDATION ==========")

df = spark.read.parquet(f"{base}/delivery_performance")

df.groupBy("delivery_status").count().show()

df.agg(
    F.count("*").alias("total_delivered_orders"),
    F.round(F.avg("actual_delivery_days"), 2).alias("average_delivery_days"),
    F.round(F.avg("delivery_delay_days"), 2).alias("average_delay_days"),
    F.sum(F.col("order_id").isNull().cast("int")).alias("null_order_ids")
).show()

# ------------------------------------------------------------
# 7. SELLER PERFORMANCE VALIDATION
# ------------------------------------------------------------

print("\n========== SELLER PERFORMANCE VALIDATION ==========")

df = spark.read.parquet(f"{base}/seller_performance")

df.agg(
    F.count("*").alias("total_seller_records"),
    F.countDistinct("seller_id").alias("unique_sellers"),
    F.sum("units_sold").alias("total_units_sold"),
    F.round(F.sum("total_revenue"), 2).alias("total_revenue")
).show()

df.orderBy("seller_revenue_rank").show(10, truncate=False)

# ------------------------------------------------------------
# 8. REVIEW ANALYSIS VALIDATION
# ------------------------------------------------------------

print("\n========== REVIEW ANALYSIS VALIDATION ==========")

df = spark.read.parquet(f"{base}/review_analysis")

df.groupBy("review_score").count().orderBy("review_score").show()

df.groupBy("sentiment_category").count().show()

df.agg(
    F.count("*").alias("total_reviews"),
    F.round(F.avg("review_score"), 2).alias("average_review_score"),
    F.countDistinct("review_id", "order_id").alias("unique_review_order_pairs")
).show()

# ------------------------------------------------------------
# 9. FINAL VALIDATION SUMMARY
# ------------------------------------------------------------

print("\n" + "=" * 70)
print("ALL GOLD TABLE VALIDATION CHECKS FINISHED")
print("=" * 70)

spark.stop()

