import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import GOLD_BASE

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Validate-Gold-Monthly-Sales").getOrCreate()

path = f"{GOLD_BASE}/sales_by_month"
df = spark.read.parquet(path)

print("========== MONTHLY SALES VALIDATION ==========")
print("Total months:", df.count())
print("Total delivered orders:", df.agg({"total_orders": "sum"}).first()[0])

print("\nMonthly sales:")
df.orderBy("order_year_month").show(30, truncate=False)

print("\nSchema:")
df.printSchema()

spark.stop()
