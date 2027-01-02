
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
    .appName("Olist-Payments-Bronze-to-Silver")
    .getOrCreate()
)

input_path = f"{RAW_BASE}/order_payments/olist_order_payments_dataset.csv"
output_path = f"{SILVER_BASE}/order_payments"

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("payment_sequential", IntegerType(), True),
    StructField("payment_type", StringType(), True),
    StructField("payment_installments", IntegerType(), True),
    StructField("payment_value", DoubleType(), True)
])

print("Reading Bronze payments data from:", input_path)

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

df = (
    df.withColumn("order_id", F.trim(F.col("order_id")))
      .withColumn("payment_type", F.trim(F.col("payment_type")))
)

valid_df = df.filter(
    F.col("order_id").isNotNull() &
    (F.col("order_id") != "") &
    F.col("payment_sequential").isNotNull() &
    (F.col("payment_sequential") > 0) &
    F.col("payment_type").isNotNull() &
    (F.col("payment_type") != "") &
    F.col("payment_installments").isNotNull() &
    (F.col("payment_installments") > 0) &
    F.col("payment_value").isNotNull() &
    (F.col("payment_value") >= 0)
)

valid_count = valid_df.count()
invalid_count = input_count - valid_count

deduplicated_df = valid_df.dropDuplicates(
    ["order_id", "payment_sequential"]
)

output_count = deduplicated_df.count()

print("========== PAYMENTS DATA QUALITY REPORT ==========")
print("Bronze records:", input_count)
print("Invalid records removed:", invalid_count)
print("Duplicate records removed:", valid_count - output_count)
print("Silver records:", output_count)

print("Writing Silver payments data to:", output_path)

(
    deduplicated_df.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Silver output:", output_path)
print("Payments Silver transformation completed successfully!")

df.unpersist()
spark.stop()
