import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import RAW_BASE, SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

spark = SparkSession.builder.appName("Olist-Category-Translation-Silver").getOrCreate()

try:
    input_path = f"{RAW_BASE}/category_translation/product_category_name_translation.csv"
    output_path = f"{SILVER_BASE}/category_translation"

    schema = StructType([
        StructField("product_category_name", StringType(), True),
        StructField("product_category_name_english", StringType(), True)
    ])

    print("Reading Bronze category translation data...")

    df = (
        spark.read
        .option("header", "true")
        .schema(schema)
        .csv(input_path)
        .cache()
    )

    input_count = df.count()

    df = (
        df.withColumn(
            "product_category_name",
            F.trim("product_category_name")
        )
        .withColumn(
            "product_category_name_english",
            F.lower(F.trim("product_category_name_english"))
        )
    )

    valid_df = df.filter(
        F.col("product_category_name").isNotNull() &
        (F.col("product_category_name") != "") &
        F.col("product_category_name_english").isNotNull() &
        (F.col("product_category_name_english") != "")
    )

    valid_count = valid_df.count()

    deduplicated_df = valid_df.dropDuplicates(
        ["product_category_name"]
    ).cache()

    output_count = deduplicated_df.count()

    print("========== CATEGORY TRANSLATION QUALITY REPORT ==========")
    print("Bronze records:", input_count)
    print("Invalid records removed:", input_count - valid_count)
    print("Duplicate records removed:", valid_count - output_count)
    print("Silver records:", output_count)

    (
        deduplicated_df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print("Silver output:", output_path)
    print("Category Translation Silver completed successfully!")

    deduplicated_df.unpersist()
    df.unpersist()

finally:
    spark.stop()