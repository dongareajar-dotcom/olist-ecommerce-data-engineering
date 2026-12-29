import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE, GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Olist-Gold-Product-Performance").getOrCreate()

base = SILVER_BASE
output = f"{GOLD_BASE}/product_performance"

print("Reading Silver datasets...")

items = spark.read.parquet(f"{base}/order_items")
products = spark.read.parquet(f"{base}/products")
categories = spark.read.parquet(f"{base}/category_translation")

# Aggregate item-level sales by product
product_sales = (
    items.groupBy("product_id")
    .agg(
        F.sum("order_item_id").alias("item_id_sum"),
        F.count("*").alias("units_sold"),
        F.countDistinct("order_id").alias("unique_orders"),
        F.round(F.sum("price"), 2).alias("total_product_revenue"),
        F.round(F.avg("price"), 2).alias("average_selling_price"),
        F.round(F.sum("freight_value"), 2).alias("total_freight")
    )
)

# Attach product and translated category details
product_details = (
    products
    .join(categories, "product_category_name", "left")
)

gold = product_sales.join(product_details, "product_id", "left")

gold = gold.drop("item_id_sum")

print("========== PRODUCT PERFORMANCE REPORT ==========")
print("Products with sales:", gold.count())
print("Distinct product IDs:", gold.select("product_id").distinct().count())

print("\nTop 10 products by revenue:")
gold.orderBy(F.desc("total_product_revenue")).select(
    "product_id",
    "product_category_name_english",
    "units_sold",
    "unique_orders",
    "total_product_revenue",
    "average_selling_price"
).show(10, truncate=False)

print("Writing Gold product performance...")

(
    gold.write
    .mode("overwrite")
    .parquet(output)
)

print("Gold output:", output)
print("Product Performance completed successfully!")

spark.stop()
