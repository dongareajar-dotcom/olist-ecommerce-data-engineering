import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Olist-Orders-Silver")
    .getOrCreate()
)

try:
    path = f"{SILVER_BASE}/orders"
    df = spark.read.parquet(path).cache()

    total_records = df.count()

    duplicate_orders = (
        total_records -
        df.select("order_id").distinct().count()
    )

    missing_order_id = df.filter(
        F.col("order_id").isNull() |
        (F.trim(F.col("order_id")) == "")
    ).count()

    missing_customer_id = df.filter(
        F.col("customer_id").isNull() |
        (F.trim(F.col("customer_id")) == "")
    ).count()

    missing_purchase_timestamp = df.filter(
        F.col("order_purchase_timestamp").isNull()
    ).count()

    missing_approved_timestamp = df.filter(
        F.col("order_approved_at").isNull()
    ).count()

    missing_carrier_timestamp = df.filter(
        F.col("order_delivered_carrier_date").isNull()
    ).count()

    missing_customer_delivery_timestamp = df.filter(
        F.col("order_delivered_customer_date").isNull()
    ).count()

    missing_estimated_delivery_timestamp = df.filter(
        F.col("order_estimated_delivery_date").isNull()
    ).count()

    missing_status = df.filter(
        F.col("order_status").isNull() |
        (F.trim(F.col("order_status")) == "")
    ).count()

    print("========== ORDERS SILVER VALIDATION ==========")
    print("Silver order records:", total_records)
    print("Duplicate order IDs:", duplicate_orders)
    print("Missing order IDs:", missing_order_id)
    print("Missing customer IDs:", missing_customer_id)
    print("Missing order status:", missing_status)
    print("Missing purchase timestamps:", missing_purchase_timestamp)
    print("Missing approval timestamps:", missing_approved_timestamp)
    print("Missing carrier timestamps:", missing_carrier_timestamp)
    print("Missing customer delivery timestamps:", missing_customer_delivery_timestamp)
    print("Missing estimated delivery timestamps:", missing_estimated_delivery_timestamp)

    print("Order status distribution:")
    df.groupBy("order_status").count().orderBy("order_status").show()

    print("Orders Silver validation completed!")

    df.unpersist()

finally:
    spark.stop()
