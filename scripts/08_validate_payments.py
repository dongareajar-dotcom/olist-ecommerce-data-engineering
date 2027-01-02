
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Olist-Silver-Payments")
    .getOrCreate()
)

path = f"{SILVER_BASE}/order_payments"

df = spark.read.parquet(path)

total_count = df.count()

duplicate_count = (
    df.groupBy("order_id", "payment_sequential")
      .count()
      .filter(F.col("count") > 1)
      .count()
)

null_key_count = df.filter(
    F.col("order_id").isNull() |
    (F.trim(F.col("order_id")) == "") |
    F.col("payment_sequential").isNull()
).count()

invalid_payment_value_count = df.filter(
    F.col("payment_value").isNull() |
    (F.col("payment_value") < 0)
).count()

invalid_installment_count = df.filter(
    F.col("payment_installments").isNull() |
    (F.col("payment_installments") <= 0)
).count()

invalid_payment_type_count = df.filter(
    F.col("payment_type").isNull() |
    (F.trim(F.col("payment_type")) == "")
).count()

print("========== PAYMENTS SILVER VALIDATION ==========")
print("Silver payment records:", total_count)
print("Duplicate composite keys:", duplicate_count)
print("Null key records:", null_key_count)
print("Invalid payment value records:", invalid_payment_value_count)
print("Invalid installment records:", invalid_installment_count)
print("Invalid payment type records:", invalid_payment_type_count)

print("\nSchema:")
df.printSchema()

print("\nSample records:")
df.show(10, truncate=False)

print("\nPayment type distribution:")
df.groupBy("payment_type").count().orderBy(
    F.desc("count")
).show(truncate=False)

print("\nPayments Silver validation completed!")

spark.stop()
