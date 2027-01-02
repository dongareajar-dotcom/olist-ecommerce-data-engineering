import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import RAW_BASE, SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

spark = SparkSession.builder.appName("Olist-Sellers-Bronze-to-Silver").getOrCreate()

try:
    input_path = f"{RAW_BASE}/sellers/olist_sellers_dataset.csv"
    output_path = f"{SILVER_BASE}/sellers"

    schema = StructType([
        StructField("seller_id", StringType(), True),
        StructField("seller_zip_code_prefix", StringType(), True),
        StructField("seller_city", StringType(), True),
        StructField("seller_state", StringType(), True)
    ])

    print("Reading Bronze sellers data...")

    df = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(input_path)
        .cache()
    )

    input_count = df.count()

    df = (
        df.withColumn("seller_id", F.trim("seller_id"))
          .withColumn("seller_zip_code_prefix", F.trim("seller_zip_code_prefix"))
          .withColumn("seller_city", F.lower(F.trim("seller_city")))
          .withColumn("seller_state", F.upper(F.trim("seller_state")))
          .withColumn(
              "seller_city",
              F.when(F.col("seller_city") == "", None)
               .otherwise(F.col("seller_city"))
          )
          .withColumn(
              "seller_state",
              F.when(F.col("seller_state") == "", None)
               .otherwise(F.col("seller_state"))
          )
    )

    valid_df = df.filter(
        F.col("seller_id").isNotNull() &
        (F.col("seller_id") != "")
    )

    valid_count = valid_df.count()

    deduplicated_df = valid_df.dropDuplicates(["seller_id"]).cache()
    output_count = deduplicated_df.count()

    invalid_locations = deduplicated_df.filter(
        F.col("seller_city").isNull() |
        F.col("seller_state").isNull() |
        F.col("seller_zip_code_prefix").isNull() |
        (F.col("seller_zip_code_prefix") == "")
    ).count()

    print("========== SELLERS DATA QUALITY REPORT ==========")
    print("Bronze records:", input_count)
    print("Invalid seller IDs removed:", input_count - valid_count)
    print("Duplicate sellers removed:", valid_count - output_count)
    print("Silver records:", output_count)
    print("Records with invalid location fields:", invalid_locations)

    (
        deduplicated_df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print("Silver output:", output_path)
    print("Sellers Silver transformation completed successfully!")

    deduplicated_df.unpersist()
    df.unpersist()

finally:
    spark.stop()