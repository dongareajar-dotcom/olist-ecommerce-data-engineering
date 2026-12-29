import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import RAW_BASE, SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

spark = (
    SparkSession.builder
    .appName("Olist-Order-Items-Bronze-to-Silver")
    .getOrCreate()
)

input_path = f"{RAW_BASE}/order_items/olist_order_items_dataset.csv"
output_path = f"{SILVER_BASE}/order_items"

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_item_id", IntegerType(), True),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("shipping_limit_date", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("freight_value", DoubleType(), True)
])

print("Reading Bronze order items data from:", input_path)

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

for column in ["order_id", "product_id", "seller_id"]:
    df = df.withColumn(column, F.trim(F.col(column)))

valid_df = df.filter(
    F.col("order_id").isNotNull() &
    (F.col("order_id") != "") &
    F.col("order_item_id").isNotNull() &
    F.col("product_id").isNotNull() &
    (F.col("product_id") != "") &
    F.col("seller_id").isNotNull() &
    (F.col("seller_id") != "") &
    F.col("price").isNotNull() &
    (F.col("price") >= 0) &
    F.col("freight_value").isNotNull() &
    (F.col("freight_value") >= 0)
)

invalid_count = input_count - valid_df.count()

deduplicated_df = valid_df.dropDuplicates(
    ["order_id", "order_item_id"]
)

silver_df = deduplicated_df.withColumn(
    "shipping_limit_date",
    F.to_timestamp("shipping_limit_date")
)

output_count = silver_df.count()

print("========== ORDER ITEMS DATA QUALITY REPORT ==========")
print("Bronze records:", input_count)
print("Invalid records removed:", invalid_count)
print("Duplicate records removed:", valid_df.count() - deduplicated_df.count())
print("Silver records:", output_count)

print("Writing Silver order items data to:", output_path)

(
    silver_df.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Silver output:", output_path)
print("Order Items Silver transformation completed successfully!")

df.unpersist()
spark.stop()
