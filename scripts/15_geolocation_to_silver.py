import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import RAW_BASE, SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

spark = SparkSession.builder.appName("Olist-Geolocation-Silver").getOrCreate()

input_path = f"{RAW_BASE}/geolocation/olist_geolocation_dataset.csv"
output_path = f"{SILVER_BASE}/geolocation"

schema = StructType([
    StructField("geolocation_zip_code_prefix", StringType(), True),
    StructField("geolocation_lat", DoubleType(), True),
    StructField("geolocation_lng", DoubleType(), True),
    StructField("geolocation_city", StringType(), True),
    StructField("geolocation_state", StringType(), True)
])

print("Reading Bronze geolocation data...")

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
    df.withColumn("geolocation_zip_code_prefix", F.trim("geolocation_zip_code_prefix"))
      .withColumn("geolocation_city", F.trim("geolocation_city"))
      .withColumn("geolocation_state", F.trim("geolocation_state"))
)

valid_df = df.filter(
    F.col("geolocation_zip_code_prefix").isNotNull() &
    (F.col("geolocation_zip_code_prefix") != "") &
    F.col("geolocation_lat").between(-90, 90) &
    F.col("geolocation_lng").between(-180, 180)
)

valid_count = valid_df.count()

deduplicated_df = valid_df.dropDuplicates()

output_count = deduplicated_df.count()

print("========== GEOLOCATION DATA QUALITY REPORT ==========")
print("Bronze records:", input_count)
print("Invalid records removed:", input_count - valid_count)
print("Exact duplicate records removed:", valid_count - output_count)
print("Silver records:", output_count)

(
    deduplicated_df.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Silver output:", output_path)
print("Geolocation Silver transformation completed successfully!")

df.unpersist()
spark.stop()
