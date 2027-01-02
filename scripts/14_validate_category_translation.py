import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Olist-Category-Translation-Silver")
    .getOrCreate()
)

try:
    path = f"{SILVER_BASE}/category_translation"
    df = spark.read.parquet(path).cache()

    total_records = df.count()

    duplicate_categories = (
        total_records -
        df.select("product_category_name").distinct().count()
    )

    missing_category_names = df.filter(
        F.col("product_category_name").isNull() |
        (F.trim(F.col("product_category_name")) == "")
    ).count()

    missing_english_names = df.filter(
        F.col("product_category_name_english").isNull() |
        (F.trim(F.col("product_category_name_english")) == "")
    ).count()

    duplicate_english_names = (
        total_records -
        df.select("product_category_name_english").distinct().count()
    )

    print("========== CATEGORY TRANSLATION SILVER VALIDATION ==========")
    print("Silver category mappings:", total_records)
    print("Duplicate Portuguese categories:", duplicate_categories)
    print("Missing Portuguese category names:", missing_category_names)
    print("Missing English translations:", missing_english_names)
    print("Repeated English translations:", duplicate_english_names)
    print("Category Translation Silver validation completed!")

    df.unpersist()

finally:
    spark.stop()
