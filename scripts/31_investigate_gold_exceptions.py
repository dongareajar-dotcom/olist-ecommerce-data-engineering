import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import GOLD_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Olist-Gold-Exception-Investigation"
).getOrCreate()

# --------------------------------------------------
# 1. INVESTIGATE SEPTEMBER 2016 PAYMENTS
# --------------------------------------------------

orders = spark.read.parquet(f"{GOLD_BASE}/order_summary")

september = orders.filter(
    (F.col("order_year_month") == "2016-09") &
    (F.col("order_status") == "delivered")
)

print("\n" + "=" * 70)
print("SEPTEMBER 2016 PAYMENT INVESTIGATION")
print("=" * 70)

september.agg(
    F.count("*").alias("delivered_orders"),
    F.sum(
        F.when(F.col("total_payment").isNull(), 1).otherwise(0)
    ).alias("orders_with_missing_payment"),
    F.sum("item_total").alias("item_revenue"),
    F.sum("freight_total").alias("freight_total"),
    F.sum("total_payment").alias("recorded_payments")
).show(truncate=False)

print("Sample orders with missing payments:")

september.filter(
    F.col("total_payment").isNull()
).select(
    "order_id",
    "customer_id",
    "order_status",
    "total_items",
    "item_total",
    "payment_count",
    "total_payment"
).show(20, truncate=False)

# --------------------------------------------------
# 2. INVESTIGATE INVALID PRODUCT DIMENSIONS
# --------------------------------------------------

products = spark.read.parquet(
    f"{GOLD_BASE}/product_performance"
)

invalid_condition = (
    (F.col("product_weight_g").isNotNull() & (F.col("product_weight_g") <= 0)) |
    (F.col("product_length_cm").isNotNull() & (F.col("product_length_cm") <= 0)) |
    (F.col("product_height_cm").isNotNull() & (F.col("product_height_cm") <= 0)) |
    (F.col("product_width_cm").isNotNull() & (F.col("product_width_cm") <= 0)) |
    (F.col("product_photos_qty").isNotNull() & (F.col("product_photos_qty") < 0)) |
    (F.col("product_name_lenght").isNotNull() & (F.col("product_name_lenght") < 0)) |
    (F.col("product_description_lenght").isNotNull() & (F.col("product_description_lenght") < 0))
)

print("\n" + "=" * 70)
print("INVALID PRODUCT DIMENSION INVESTIGATION")
print("=" * 70)

invalid_products = products.filter(invalid_condition)

print("Invalid product count:", invalid_products.count())

invalid_products.select(
    "product_id",
    "product_name_lenght",
    "product_description_lenght",
    "product_photos_qty",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm"
).show(20, truncate=False)

print("\nException investigation completed.")

spark.stop()
