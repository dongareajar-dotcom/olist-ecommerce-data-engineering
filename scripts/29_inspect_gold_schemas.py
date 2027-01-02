import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import GOLD_BASE
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName(
    "Olist-Gold-Schema-Inspection"
).getOrCreate()

tables = [
    "order_summary",
    "sales_by_month",
    "product_performance",
    "customer_rfm",
    "delivery_performance",
    "seller_performance",
    "review_analysis"
]

for table in tables:
    print("\n" + "=" * 65)
    print("GOLD TABLE:", table)
    print("=" * 65)

    df = spark.read.parquet(f"{GOLD_BASE}/{table}")

    print("Columns:", df.columns)
    df.printSchema()

spark.stop()
