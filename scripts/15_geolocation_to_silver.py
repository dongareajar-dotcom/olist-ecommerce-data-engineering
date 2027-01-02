@'
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Validate-Olist-Geolocation-Silver"
).getOrCreate()

try:
    path = f"{SILVER_BASE}/geolocation"
    df = spark.read.parquet(path).cache()

    total_records = df.count()
    duplicate_records = total_records - df.dropDuplicates().count()

    missing_zip = df.filter(
        F.col("geolocation_zip_code_prefix").isNull() |
        (F.trim(F.col("geolocation_zip_code_prefix")) == "")
    ).count()

    invalid_coordinates = df.filter(
        F.col("geolocation_lat").isNull() |
        F.col("geolocation_lng").isNull() |
        (~F.col("geolocation_lat").between(-90, 90)) |
        (~F.col("geolocation_lng").between(-180, 180))
    ).count()

    missing_city = df.filter(
        F.col("geolocation_city").isNull() |
        (F.trim(F.col("geolocation_city")) == "")
    ).count()

    missing_state = df.filter(
        F.col("geolocation_state").isNull() |
        (F.trim(F.col("geolocation_state")) == "")
    ).count()

    print("========== GEOLOCATION SILVER VALIDATION ==========")
    print("Silver geolocation records:", total_records)
    print("Duplicate exact records:", duplicate_records)
    print("Missing ZIP prefixes:", missing_zip)
    print("Invalid coordinates:", invalid_coordinates)
    print("Missing city records:", missing_city)
    print("Missing state records:", missing_state)

    print("\nSchema:")
    df.printSchema()

    print("\nSample records:")
    df.show(5, truncate=False)

    print("\nGeolocation Silver validation completed!")

    df.unpersist()

finally:
    spark.stop()
