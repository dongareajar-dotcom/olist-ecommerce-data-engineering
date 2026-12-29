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

orders = spark.read.parquet(f"{base}/orders")
customers = spark.read.parquet(f"{base}/customers")
items = spark.read.parquet(f"{base}/order_items")

delivered = orders.filter(
    (F.col("order_status") == "delivered") &
    F.col("order_purchase_timestamp").isNotNull()
)

order_values = (
    items.groupBy("order_id")
    .agg(F.sum("price").alias("order_value"))
)

customer_metrics = (
    delivered.join(order_values, "order_id", "inner")
    .groupBy("customer_id")
    .agg(
        F.max("order_purchase_timestamp").alias("last_purchase_date"),
        F.countDistinct("order_id").alias("frequency"),
        F.round(F.sum("order_value"), 2).alias("monetary")
    )
)

reference = delivered.agg(
    F.date_add(F.to_date(F.max("order_purchase_timestamp")), 1)
    .alias("reference_date")
)

rfm = (
    customer_metrics.crossJoin(reference)
    .withColumn(
        "recency_days",
        F.datediff(F.col("reference_date"), F.to_date("last_purchase_date"))
    )
    .join(customers, "customer_id", "left")
    .withColumn(
        "customer_segment",
        F.when(
            (F.col("frequency") >= 3) & (F.col("monetary") >= 500),
            "High Value"
        )
        .when(F.col("frequency") >= 2, "Loyal")
        .otherwise("Regular")
    )
)

rfm.write.mode("overwrite").parquet(output)

print("========== CUSTOMER RFM REPORT ==========")
print("Total customers:", rfm.count())
rfm.groupBy("customer_segment").count().show()
rfm.select(
    "customer_id", "recency_days", "frequency",
    "monetary", "customer_segment"
).show(10, truncate=False)

spark.stop()
