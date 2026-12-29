import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import GOLD_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Olist-Gold-Sales-By-Month").getOrCreate()

input_path = f"{GOLD_BASE}/order_summary"
output_path = f"{GOLD_BASE}/sales_by_month"

print("Reading Gold order summary...")

orders = spark.read.parquet(input_path)

delivered = orders.filter(
    F.col("order_status") == "delivered"
)

monthly_sales = (
    delivered
    .filter(F.col("order_purchase_timestamp").isNotNull())
    .withColumn(
        "order_year_month",
        F.date_format("order_purchase_timestamp", "yyyy-MM")
    )
    .groupBy("order_year_month")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.round(F.sum("item_total"), 2).alias("total_item_revenue"),
        F.round(F.sum("freight_total"), 2).alias("total_freight"),
        F.round(F.sum("total_payment"), 2).alias("total_payments"),
        F.round(F.avg("item_total"), 2).alias("average_order_value"),
        F.round(F.avg("delivery_days"), 2).alias("average_delivery_days"),
        F.round(F.avg("average_review_score"), 2).alias("average_review_score")
    )
    .withColumn(
        "revenue_per_order",
        F.round(F.col("total_item_revenue") / F.col("total_orders"), 2)
    )
    .orderBy("order_year_month")
)

print("========== MONTHLY SALES REPORT ==========")
print("Monthly records:", monthly_sales.count())

monthly_sales.show(30, truncate=False)

(
    monthly_sales.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Gold output:", output_path)
print("Monthly sales transformation completed successfully!")

spark.stop()
