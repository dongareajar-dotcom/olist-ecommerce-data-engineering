import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE, GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Olist-Gold-Delivery-Performance"
).getOrCreate()

base = SILVER_BASE
output = f"{GOLD_BASE}/delivery_performance"

orders = spark.read.parquet(f"{base}/orders")
customers = spark.read.parquet(f"{base}/customers")

# Keep delivered orders with all required timestamps
delivery = orders.filter(
    (F.col("order_status") == "delivered") &
    F.col("order_purchase_timestamp").isNotNull() &
    F.col("order_delivered_customer_date").isNotNull() &
    F.col("order_estimated_delivery_date").isNotNull()
)

# Calculate delivery metrics
delivery = (
    delivery
    .withColumn(
        "actual_delivery_days",
        F.datediff(
            F.to_date("order_delivered_customer_date"),
            F.to_date("order_purchase_timestamp")
        )
    )
    .withColumn(
        "estimated_delivery_days",
        F.datediff(
            F.to_date("order_estimated_delivery_date"),
            F.to_date("order_purchase_timestamp")
        )
    )
    .withColumn(
        "delivery_delay_days",
        F.datediff(
            F.to_date("order_delivered_customer_date"),
            F.to_date("order_estimated_delivery_date")
        )
    )
    .withColumn(
        "delivery_status",
        F.when(F.col("delivery_delay_days") > 0, "Late")
         .otherwise("On Time")
    )
)

# Check invalid delivery durations
invalid_actual = delivery.filter(
    F.col("actual_delivery_days") < 0
).count()

invalid_estimated = delivery.filter(
    F.col("estimated_delivery_days") < 0
).count()

print("Invalid actual delivery durations:", invalid_actual)
print("Invalid estimated delivery durations:", invalid_estimated)

# Add customer location
customer_lookup = customers.select(
    "customer_id",
    "customer_city",
    "customer_state"
)

gold = delivery.join(
    customer_lookup,
    "customer_id",
    "left"
)

# Select final Gold columns
gold = gold.select(
    "order_id",
    "customer_id",
    "customer_city",
    "customer_state",
    "order_purchase_timestamp",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "actual_delivery_days",
    "estimated_delivery_days",
    "delivery_delay_days",
    "delivery_status"
)

print("========== GOLD DELIVERY PERFORMANCE ==========")

print("Total delivered orders:", gold.count())

print("Duplicate order IDs:", gold.count() - gold.select("order_id").distinct().count())

print("Delivery status distribution:")
gold.groupBy("delivery_status").count().show()

print("Average actual delivery days:")
gold.select(
    F.round(F.avg("actual_delivery_days"), 2).alias(
        "average_actual_delivery_days"
    )
).show()

print("Delivery performance by state:")
gold.groupBy("customer_state").agg(
    F.count("*").alias("total_orders"),
    F.round(F.avg("actual_delivery_days"), 2).alias(
        "average_delivery_days"
    ),
    F.round(F.avg("delivery_delay_days"), 2).alias(
        "average_delay_days"
    )
).orderBy("average_delivery_days").show()

print("Top 10 latest deliveries:")
gold.orderBy(
    F.desc("delivery_delay_days")
).select(
    "order_id",
    "customer_state",
    "actual_delivery_days",
    "estimated_delivery_days",
    "delivery_delay_days",
    "delivery_status"
).show(10, truncate=False)

gold.write.mode("overwrite").parquet(output)

print("Gold output:", output)
print("Gold delivery performance completed successfully!")

spark.stop()
