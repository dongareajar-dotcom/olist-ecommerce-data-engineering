import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Validate-Olist-Products-Silver").getOrCreate()

try:
    path = f"{SILVER_BASE}/products"
    df = spark.read.parquet(path)

    total_records = df.count()

    duplicate_ids = (
        df.groupBy("product_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    missing_ids = df.filter(
        F.col("product_id").isNull() |
        (F.trim(F.col("product_id")) == "")
    ).count()

    invalid_dimensions = (
        (F.col("product_name_lenght") < 0) |
        (F.col("product_description_lenght") < 0) |
        (F.col("product_photos_qty") < 0) |
        (F.col("product_weight_g") <= 0) |
        (F.col("product_length_cm") <= 0) |
        (F.col("product_height_cm") <= 0) |
        (F.col("product_width_cm") <= 0)
    )

    invalid_dimension_count = df.filter(invalid_dimensions).count()

    print("========== PRODUCTS SILVER VALIDATION ==========")
    print("Silver product records:", total_records)
    print("Duplicate product IDs:", duplicate_ids)
    print("Missing product IDs:", missing_ids)
    print("Records with invalid dimensions:", invalid_dimension_count)

    print("\nSchema:")
    df.printSchema()

    print("\nSample records:")
    df.show(5, truncate=False)

    print("\nMissing values by column:")
    df.select([
        F.sum(F.col(c).isNull().cast("int")).alias(c)
        for c in df.columns
    ]).show()

    print("\nProducts Silver validation completed!")

finally:
    spark.stop()