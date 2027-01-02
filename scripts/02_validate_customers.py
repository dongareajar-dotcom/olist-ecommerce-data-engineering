import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Olist-Customers-Silver")
    .getOrCreate()
)

try:
    path = f"{SILVER_BASE}/customers"
    df = spark.read.parquet(path).cache()

    total_records = df.count()

    duplicate_ids = (
        total_records -
        df.select("customer_id").distinct().count()
    )

    missing_customer_id = df.filter(
        F.col("customer_id").isNull() |
        (F.trim(F.col("customer_id")) == "")
    ).count()

    missing_unique_id = df.filter(
        F.col("customer_unique_id").isNull() |
        (F.trim(F.col("customer_unique_id")) == "")
    ).count()

    missing_zip = df.filter(
        F.col("customer_zip_code_prefix").isNull() |
        (F.trim(F.col("customer_zip_code_prefix")) == "")
    ).count()

    missing_city = df.filter(
        F.col("customer_city").isNull() |
        (F.trim(F.col("customer_city")) == "")
    ).count()

    missing_state = df.filter(
        F.col("customer_state").isNull() |
        (F.trim(F.col("customer_state")) == "")
    ).count()

    print("========== CUSTOMERS SILVER VALIDATION ==========")
    print("Silver customer records:", total_records)
    print("Duplicate customer IDs:", duplicate_ids)
    print("Missing customer IDs:", missing_customer_id)
    print("Missing unique IDs:", missing_unique_id)
    print("Missing ZIP prefixes:", missing_zip)
    print("Missing city records:", missing_city)
    print("Missing state records:", missing_state)
    print("Customers Silver validation completed!")

    df.unpersist()

finally:
    spark.stop()
