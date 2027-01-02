import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE, GOLD_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Olist-Gold-Revenue-Reconciliation"
).getOrCreate()

items = spark.read.parquet(f"{SILVER_BASE}/order_items")
orders = spark.read.parquet(f"{SILVER_BASE}/orders")

product_gold = spark.read.parquet(
    f"{GOLD_BASE}/product_performance"
)

seller_gold = spark.read.parquet(
    f"{GOLD_BASE}/seller_performance"
)

rfm_gold = spark.read.parquet(
    f"{GOLD_BASE}/customer_rfm"
)

# All order item revenue
all_revenue = items.agg(
    F.sum("price").alias("revenue")
).first()["revenue"]

# Delivered order item revenue
delivered_orders = orders.filter(
    F.col("order_status") == "delivered"
).select("order_id")

delivered_items = items.join(
    delivered_orders,
    "order_id",
    "inner"
)

delivered_revenue = delivered_items.agg(
    F.sum("price").alias("revenue")
).first()["revenue"]

seller_revenue = seller_gold.agg(
    F.sum("total_revenue").alias("revenue")
).first()["revenue"]

rfm_revenue = rfm_gold.agg(
    F.sum("monetary").alias("revenue")
).first()["revenue"]

product_gold_revenue = product_gold.agg(
    F.sum("total_product_revenue").alias("revenue")
).first()["revenue"]

print("=" * 65)
print("       GOLD REVENUE RECONCILIATION")
print("=" * 65)

print("Silver all-order item revenue:", round(all_revenue, 2))
print("Product Gold revenue:", round(product_gold_revenue, 2))
print("Silver delivered item revenue:", round(delivered_revenue, 2))
print("Seller Gold revenue:", round(seller_revenue, 2))
print("Customer RFM monetary:", round(rfm_revenue, 2))

print("\nReconciliation differences:")
print(
    "Product Gold vs Silver all orders:",
    round(product_gold_revenue - all_revenue, 2)
)
print(
    "Delivered items vs Seller Gold:",
    round(delivered_revenue - seller_revenue, 2)
)
print(
    "Delivered items vs Customer RFM:",
    round(delivered_revenue - rfm_revenue, 2)
)
print(
    "Seller Gold vs Customer RFM:",
    round(seller_revenue - rfm_revenue, 2)
)

print("\nRevenue reconciliation completed.")

spark.stop()
