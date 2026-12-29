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
    .appName("Olist-Customers-Bronze-to-Silver")
    .getOrCreate()
)

input_path = f"{RAW_BASE}/customers/olist_customers_dataset.csv"
output_path = f"{SILVER_BASE}/customers"

schema = StructType([
    StructField("customer_id", StringType(), True),
    StructField("customer_unique_id", StringType(), True),
    StructField("customer_zip_code_prefix", StringType(), True),
    StructField("customer_city", StringType(), True),
    StructField("customer_state", StringType(), True)
])

print("Reading Bronze customers data from:", input_path)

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
    F.col("customer_id").isNotNull() &
    (F.col("customer_id") != "")
)

invalid_count = input_count - valid_df.count()

silver_df = valid_df.dropDuplicates(["customer_id"])

output_count = silver_df.count()

print("========== CUSTOMERS DATA QUALITY REPORT ==========")
print("Bronze records:", input_count)
print("Invalid records removed:", invalid_count)
print("Silver records:", output_count)
print("Duplicate records removed:", valid_df.count() - output_count)

print("Writing Silver Parquet data to:", output_path)

(
    silver_df.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Silver output:", output_path)
print("Customers Silver transformation completed successfully!")

df.unpersist()
spark.stop()
