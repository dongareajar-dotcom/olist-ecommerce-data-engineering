import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE, GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName(
    "Olist-Gold-Seller-Performance"
).getOrCreate()

base = SILVER_BASE
output = f"{GOLD_BASE}/seller_performance"

# Read Silver datasets
orders = spark.read.parquet(f"{base}/orders")
items = spark.read.parquet(f"{base}/order_items")
sellers = spark.read.parquet(f"{base}/sellers")

# Consider delivered orders only
delivered_orders = (
    orders
    .filter(F.col("order_status") == "delivered")
    .select("order_id")
    .distinct()
)

# Keep items belonging to delivered orders
delivered_items = items.join(
    delivered_orders,
    "order_id",
    "inner"
)

# Aggregate seller-level performance
seller_metrics = (
    delivered_items
    .groupBy("seller_id")
    .agg(
        F.count("*").alias("units_sold"),
        F.countDistinct("order_id").alias("total_orders"),
        F.countDistinct("product_id").alias("unique_products"),
        F.round(F.sum("price"), 2).alias("total_revenue"),
        F.round(F.avg("price"), 2).alias("average_selling_price"),
        F.round(F.sum("freight_value"), 2).alias("total_freight")
    )
)

# Add seller information
gold = seller_metrics.join(
    sellers,
    "seller_id",
    "left"
)

# Add revenue ranking
gold = gold.withColumn(
    "seller_revenue_rank",
    F.dense_rank().over(
        Window.orderBy(F.desc("total_revenue"))
    )
)

# Final Gold columns
gold = gold.select(
    "seller_id",
    "seller_zip_code_prefix",
    "seller_city",
    "seller_state",
    "units_sold",
    "total_orders",
    "unique_products",
    "total_revenue",
    "average_selling_price",
    "total_freight",
    "seller_revenue_rank"
)

# Seller performance report
print("========== GOLD SELLER PERFORMANCE ==========")

total_sellers = gold.count()
distinct_sellers = gold.select("seller_id").distinct().count()

print("Total sellers:", total_sellers)
print("Distinct seller IDs:", distinct_sellers)
print("Duplicate seller IDs:", total_sellers - distinct_sellers)

print("\nTop 10 sellers by revenue:")
gold.orderBy(
    F.desc("total_revenue")
).show(10, truncate=False)

print("\nSeller performance by state:")
gold.groupBy("seller_state").agg(
    F.countDistinct("seller_id").alias("total_sellers"),
    F.sum("units_sold").alias("total_units_sold"),
    F.round(F.sum("total_revenue"), 2).alias("total_revenue")
).orderBy(
    F.desc("total_revenue")
).show(30, truncate=False)

print("\nOverall seller metrics:")
gold.agg(
    F.countDistinct("seller_id").alias("total_sellers"),
    F.sum("units_sold").alias("total_units_sold"),
    F.sum("total_orders").alias("seller_order_counts"),
    F.round(F.sum("total_revenue"), 2).alias("total_revenue")
).show()

# Save Gold dataset
gold.write.mode("overwrite").parquet(output)

print("Gold output:", output)
print("Gold seller performance completed successfully!")

spark.stop()
