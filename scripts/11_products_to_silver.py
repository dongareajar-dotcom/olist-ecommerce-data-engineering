
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import RAW_BASE, SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

spark = (
    SparkSession.builder
    .appName("Olist-Products-Bronze-to-Silver")
    .getOrCreate()
)

input_path = f"{RAW_BASE}/products/olist_products_dataset.csv"
output_path = f"{SILVER_BASE}/products"

schema = StructType([
    StructField("product_id", StringType(), True),
    StructField("product_category_name", StringType(), True),
    StructField("product_name_lenght", IntegerType(), True),
    StructField("product_description_lenght", IntegerType(), True),
    StructField("product_photos_qty", IntegerType(), True),
    StructField("product_weight_g", IntegerType(), True),
    StructField("product_length_cm", IntegerType(), True),
    StructField("product_height_cm", IntegerType(), True),
    StructField("product_width_cm", IntegerType(), True)
])

print("Reading Bronze products data from:", input_path)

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
    df.withColumn("product_id", F.trim(F.col("product_id")))
      .withColumn(
          "product_category_name",
          F.trim(F.col("product_category_name"))
      )
      .withColumn(
          "product_category_name",
          F.when(
              F.col("product_category_name") == "",
              None
          ).otherwise(F.col("product_category_name"))
      )
)

valid_df = df.filter(
    F.col("product_id").isNotNull() &
    (F.col("product_id") != "")
)

valid_count = valid_df.count()

invalid_count = input_count - valid_count

deduplicated_df = valid_df.dropDuplicates(["product_id"])

output_count = deduplicated_df.count()

invalid_dimension_count = deduplicated_df.filter(
    (F.col("product_name_lenght") < 0) |
    (F.col("product_description_lenght") < 0) |
    (F.col("product_photos_qty") < 0) |
    (F.col("product_weight_g") <= 0) |
    (F.col("product_length_cm") <= 0) |
    (F.col("product_height_cm") <= 0) |
    (F.col("product_width_cm") <= 0)
).count()

print("========== PRODUCTS DATA QUALITY REPORT ==========")
print("Bronze records:", input_count)
print("Invalid product IDs removed:", invalid_count)
print("Duplicate products removed:", valid_count - output_count)
print("Silver records:", output_count)
print("Records with invalid dimensions:", invalid_dimension_count)

print("Writing Silver products data to:", output_path)

(
    deduplicated_df.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Silver output:", output_path)
print("Products Silver transformation completed successfully!")

df.unpersist()
spark.stop()
