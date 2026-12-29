import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import RAW_BASE, SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

spark = (
    SparkSession.builder
    .appName("Olist-Orders-Bronze-to-Silver")
    .getOrCreate()
)

input_path = f"{RAW_BASE}/orders/olist_orders_dataset.csv"
output_path = f"{SILVER_BASE}/orders"

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", StringType(), True),
    StructField("order_approved_at", StringType(), True),
    StructField("order_delivered_carrier_date", StringType(), True),
    StructField("order_delivered_customer_date", StringType(), True),
    StructField("order_estimated_delivery_date", StringType(), True)
])

print("Reading Bronze orders data from:", input_path)

df = (
    spark.read
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .option("quote", '"')
    .option("escape", '"')
    .schema(schema)
    .csv(input_path)
    .cache()
)

input_count = df.count()

for column in df.columns:
    df = df.withColumn(column, F.trim(F.col(column)))

valid_df = df.filter(
    F.col("order_id").isNotNull() &
    (F.col("order_id") != "") &
    F.col("customer_id").isNotNull() &
    (F.col("customer_id") != "")
)

invalid_count = input_count - valid_df.count()

deduplicated_df = valid_df.dropDuplicates(["order_id"])

silver_df = (
    deduplicated_df
    .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
    .withColumn("order_approved_at", F.to_timestamp("order_approved_at"))
    .withColumn("order_delivered_carrier_date", F.to_timestamp("order_delivered_carrier_date"))
    .withColumn("order_delivered_customer_date", F.to_timestamp("order_delivered_customer_date"))
    .withColumn("order_estimated_delivery_date", F.to_timestamp("order_estimated_delivery_date"))
)

output_count = silver_df.count()

print("========== ORDERS DATA QUALITY REPORT ==========")
print("Bronze records:", input_count)
print("Invalid records removed:", invalid_count)
print("Duplicate records removed:", valid_df.count() - deduplicated_df.count())
print("Silver records:", output_count)

print("Writing Silver orders data to:", output_path)

(
    silver_df.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Silver output:", output_path)
print("Orders Silver transformation completed successfully!")

df.unpersist()
spark.stop()
