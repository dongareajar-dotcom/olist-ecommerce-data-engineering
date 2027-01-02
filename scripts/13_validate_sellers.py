import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Olist-Sellers-Silver")
    .getOrCreate()
)

try:
    path = f"{SILVER_BASE}/sellers"
    df = spark.read.parquet(path).cache()

    total_records = df.count()

    duplicate_sellers = (
        total_records -
        df.select("seller_id").distinct().count()
    )

    missing_seller_id = df.filter(
        F.col("seller_id").isNull() |
        (F.trim(F.col("seller_id")) == "")
    ).count()

    missing_zip = df.filter(
        F.col("seller_zip_code_prefix").isNull() |
        (F.trim(F.col("seller_zip_code_prefix")) == "")
    ).count()

    missing_city = df.filter(
        F.col("seller_city").isNull() |
        (F.trim(F.col("seller_city")) == "")
    ).count()

    missing_state = df.filter(
        F.col("seller_state").isNull() |
        (F.trim(F.col("seller_state")) == "")
    ).count()

    invalid_state = df.filter(
        F.col("seller_state").isNotNull() &
        (~F.col("seller_state").rlike("^[A-Z]{2}$"))
    ).count()

    print("========== SELLERS SILVER VALIDATION ==========")
    print("Silver seller records:", total_records)
    print("Duplicate seller IDs:", duplicate_sellers)
    print("Missing seller IDs:", missing_seller_id)
    print("Missing ZIP prefixes:", missing_zip)
    print("Missing city records:", missing_city)
    print("Missing state records:", missing_state)
    print("Invalid state codes:", invalid_state)
    print("Sellers Silver validation completed!")

    df.unpersist()

finally:
    spark.stop()
