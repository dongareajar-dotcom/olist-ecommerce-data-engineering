import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE, GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Olist-Gold-Customer-RFM").getOrCreate()

base = SILVER_BASE
output = f"{GOLD_BASE}/customer_rfm"

print("Reading Silver datasets...")

orders = spark.read.parquet(f"{base}/orders")
customers = spark.read.parquet(f"{base}/customers")
items = spark.read.parquet(f"{base}/order_items")

# Keep delivered orders with valid purchase timestamps
delivered = orders.filter(
    (F.col("order_status") == "delivered") &
    F.col("order_purchase_timestamp").isNotNull()
)

# Calculate order-level product value
order_values = (
    items.groupBy("order_id")
    .agg(
        F.sum("price").alias("order_value")
    )
)

# Attach the actual customer identity to each order
customer_orders = (
    delivered
    .join(
        customers.select("customer_id", "customer_unique_id"),
        "customer_id",
        "inner"
    )
    .join(order_values, "order_id", "inner")
)

# Calculate customer-level RFM metrics
customer_metrics = (
    customer_orders
    .groupBy("customer_unique_id")
    .agg(
        F.max("order_purchase_timestamp").alias("last_purchase_date"),
        F.countDistinct("order_id").alias("frequency"),
        F.round(F.sum("order_value"), 2).alias("monetary"),
        F.countDistinct("customer_id").alias("customer_id_count")
    )
)

# Reference date = latest purchase date + 1 day
reference = delivered.agg(
    F.date_add(
        F.to_date(F.max("order_purchase_timestamp")), 1
    ).alias("reference_date")
)

# Calculate recency and customer segments
rfm = (
    customer_metrics
    .crossJoin(reference)
    .withColumn(
        "recency_days",
        F.datediff(
            F.col("reference_date"),
            F.to_date("last_purchase_date")
        )
    )
    .withColumn(
        "customer_segment",
        F.when(
            (F.col("frequency") >= 3) &
            (F.col("monetary") >= 500),
            "High Value"
        )
        .when(
            F.col("frequency") >= 2,
            "Loyal"
        )
        .otherwise("Regular")
    )
)

print("========== CUSTOMER RFM REPORT ==========")
print("Total unique customers:", rfm.count())
print("Distinct unique customer IDs:", rfm.select("customer_unique_id").distinct().count())

print("\nCustomer segment distribution:")
rfm.groupBy("customer_segment").count().show()

print("\nSample RFM records:")
rfm.select(
    "customer_unique_id",
    "recency_days",
    "frequency",
    "monetary",
    "customer_id_count",
    "customer_segment"
).show(10, truncate=False)

rfm.write.mode("overwrite").parquet(output)

print("Gold output:", output)
print("Customer RFM transformation completed successfully!")

spark.stop()
