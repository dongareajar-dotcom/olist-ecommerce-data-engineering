import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import GOLD_BASE
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Olist-Final-Gold-Quality-Audit"
).getOrCreate()

tables = {
    "order_summary": ("order_id", ["order_id", "customer_id"]),
    "sales_by_month": ("order_year_month", ["order_year_month"]),
    "product_performance": ("product_id", ["product_id"]),
    "customer_rfm": ("customer_unique_id", ["customer_unique_id"]),
    "delivery_performance": ("order_id", ["order_id"]),
    "seller_performance": ("seller_id", ["seller_id"]),
    "review_analysis": (
        ["review_id", "order_id"],
        ["review_id", "order_id"]
    )
}

results = []

def record_check(table, check, failures):
    status = "PASS" if failures == 0 else "REVIEW"
    results.append((table, check, failures, status))
    print(f"{status}: {table} | {check} | Issues: {failures}")

print("\n" + "=" * 75)
print("             FINAL GOLD DATA QUALITY AUDIT")
print("=" * 75)

data = {}

# --------------------------------------------------
# 1. LOAD TABLES AND CHECK KEYS
# --------------------------------------------------

for table, (key, required_columns) in tables.items():

    df = spark.read.parquet(f"{GOLD_BASE}/{table}")
    data[table] = df

    total = df.count()

    print("\n" + "-" * 75)
    print("TABLE:", table)
    print("TOTAL RECORDS:", total)

    # Null key checks
    if isinstance(key, list):
        null_condition = None
        for col_name in key:
            condition = F.col(col_name).isNull()
            null_condition = (
                condition if null_condition is None
                else null_condition | condition
            )
        duplicate_group = key
    else:
        null_condition = F.col(key).isNull()
        duplicate_group = [key]

    null_keys = df.filter(null_condition).count()

    duplicates = (
        df.groupBy(*duplicate_group)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    record_check(table, "Missing primary/business keys", null_keys)
    record_check(table, "Duplicate primary/business keys", duplicates)

    # Required fields
    for col_name in required_columns:
        missing = df.filter(
            F.col(col_name).isNull() |
            (F.trim(F.col(col_name)) == "")
        ).count()

        record_check(
            table,
            f"Missing {col_name}",
            missing
        )

# --------------------------------------------------
# 2. ORDER SUMMARY CHECKS
# --------------------------------------------------

df = data["order_summary"]

for col_name in [
    "total_items",
    "unique_products",
    "unique_sellers",
    "payment_count",
    "review_count"
]:
    invalid = df.filter(F.col(col_name) < 0).count()
    record_check("order_summary", f"Negative {col_name}", invalid)

for col_name in ["item_total", "freight_total"]:
    invalid = df.filter(
        F.col(col_name).isNotNull() &
        (F.col(col_name) < 0)
    ).count()
    record_check("order_summary", f"Negative {col_name}", invalid)

invalid_scores = df.filter(
    F.col("average_review_score").isNotNull() &
    ~F.col("average_review_score").between(1, 5)
).count()

record_check("order_summary", "Invalid average review score", invalid_scores)

invalid_delivery = df.filter(
    F.col("delivery_days").isNotNull() &
    (F.col("delivery_days") < 0)
).count()

record_check("order_summary", "Negative delivery days", invalid_delivery)

# --------------------------------------------------
# 3. MONTHLY SALES CHECKS
# --------------------------------------------------

df = data["sales_by_month"]

for col_name in [
    "total_orders",
    "total_item_revenue",
    "total_freight",
    "average_order_value",
    "revenue_per_order"
]:
    invalid = df.filter(
        F.col(col_name).isNotNull() &
        (F.col(col_name) < 0)
    ).count()

    record_check("sales_by_month", f"Negative {col_name}", invalid)

# total_payments can legitimately be NULL
null_payments = df.filter(F.col("total_payments").isNull()).count()

record_check(
    "sales_by_month",
    "Missing total_payments (informational)",
    null_payments
)

# --------------------------------------------------
# 4. PRODUCT PERFORMANCE CHECKS
# --------------------------------------------------

df = data["product_performance"]

for col_name in [
    "units_sold",
    "unique_orders",
    "total_product_revenue",
    "average_selling_price",
    "total_freight"
]:
    invalid = df.filter(
        F.col(col_name).isNotNull() &
        (F.col(col_name) < 0)
    ).count()

    record_check("product_performance", f"Negative {col_name}", invalid)

invalid_units = df.filter(F.col("units_sold") <= 0).count()

record_check("product_performance", "Non-positive units sold", invalid_units)

invalid_dimensions = df.filter(
    (F.col("product_weight_g").isNotNull() & (F.col("product_weight_g") <= 0)) |
    (F.col("product_length_cm").isNotNull() & (F.col("product_length_cm") <= 0)) |
    (F.col("product_height_cm").isNotNull() & (F.col("product_height_cm") <= 0)) |
    (F.col("product_width_cm").isNotNull() & (F.col("product_width_cm") <= 0)) |
    (F.col("product_photos_qty").isNotNull() & (F.col("product_photos_qty") < 0)) |
    (F.col("product_name_lenght").isNotNull() & (F.col("product_name_lenght") < 0)) |
    (F.col("product_description_lenght").isNotNull() & (F.col("product_description_lenght") < 0))
).count()

record_check(
    "product_performance",
    "Invalid product dimensions (known Silver exceptions)",
    invalid_dimensions
)

# --------------------------------------------------
# 5. CUSTOMER RFM CHECKS
# --------------------------------------------------

df = data["customer_rfm"]

for col_name in ["frequency", "monetary", "recency_days", "customer_id_count"]:
    invalid = df.filter(
        F.col(col_name).isNull() |
        (F.col(col_name) < 0)
    ).count()

    record_check("customer_rfm", f"Invalid {col_name}", invalid)

valid_segments = ["High Value", "Loyal", "Regular"]

invalid_segments = df.filter(
    F.col("customer_segment").isNull() |
    ~F.col("customer_segment").isin(valid_segments)
).count()

record_check("customer_rfm", "Invalid customer segments", invalid_segments)

# --------------------------------------------------
# 6. DELIVERY PERFORMANCE CHECKS
# --------------------------------------------------

df = data["delivery_performance"]

for col_name in ["actual_delivery_days", "estimated_delivery_days"]:
    invalid = df.filter(
        F.col(col_name).isNull() |
        (F.col(col_name) < 0)
    ).count()

    record_check("delivery_performance", f"Invalid {col_name}", invalid)

invalid_status = df.filter(
    F.col("delivery_status").isNull() |
    ~F.col("delivery_status").isin(["Late", "On Time"])
).count()

record_check("delivery_performance", "Invalid delivery status", invalid_status)

incorrect_delay = df.filter(
    F.col("delivery_delay_days") != (
        F.datediff(
            F.to_date("order_delivered_customer_date"),
            F.to_date("order_estimated_delivery_date")
        )
    )
).count()

record_check(
    "delivery_performance",
    "Delivery delay calculation mismatch",
    incorrect_delay
)

# --------------------------------------------------
# 7. SELLER PERFORMANCE CHECKS
# --------------------------------------------------

df = data["seller_performance"]

for col_name in [
    "units_sold",
    "total_orders",
    "unique_products",
    "total_revenue",
    "average_selling_price",
    "total_freight"
]:
    invalid = df.filter(
        F.col(col_name).isNull() |
        (F.col(col_name) < 0)
    ).count()

    record_check("seller_performance", f"Invalid {col_name}", invalid)

invalid_rank = df.filter(
    F.col("seller_revenue_rank").isNull() |
    (F.col("seller_revenue_rank") <= 0)
).count()

record_check("seller_performance", "Invalid seller revenue rank", invalid_rank)

# --------------------------------------------------
# 8. REVIEW ANALYSIS CHECKS
# --------------------------------------------------

df = data["review_analysis"]

invalid_scores = df.filter(
    F.col("review_score").isNull() |
    ~F.col("review_score").between(1, 5)
).count()

record_check("review_analysis", "Invalid review scores", invalid_scores)

invalid_sentiment = df.filter(
    F.col("sentiment_category").isNull() |
    ~F.col("sentiment_category").isin(["Positive", "Neutral", "Negative"])
).count()

record_check("review_analysis", "Invalid sentiment categories", invalid_sentiment)

incorrect_sentiment = df.filter(
    ((F.col("review_score") >= 4) & (F.col("sentiment_category") != "Positive")) |
    ((F.col("review_score") == 3) & (F.col("sentiment_category") != "Neutral")) |
    ((F.col("review_score") <= 2) & (F.col("sentiment_category") != "Negative"))
).count()

record_check("review_analysis", "Sentiment mapping mismatch", incorrect_sentiment)

# --------------------------------------------------
# 9. CROSS-TABLE RECONCILIATION
# --------------------------------------------------

order_summary = data["order_summary"]
monthly_sales = data["sales_by_month"]
delivery = data["delivery_performance"]
seller = data["seller_performance"]
rfm = data["customer_rfm"]
product = data["product_performance"]

delivered_orders = order_summary.filter(
    (F.col("order_status") == "delivered") &
    F.col("order_purchase_timestamp").isNotNull()
).count()

monthly_orders = monthly_sales.agg(
    F.sum("total_orders").alias("n")
).first()["n"] or 0

record_check(
    "cross_table",
    "Delivered order count vs monthly sales",
    abs(delivered_orders - monthly_orders)
)

product_revenue = product.agg(
    F.sum("total_product_revenue").alias("n")
).first()["n"] or 0

seller_revenue = seller.agg(
    F.sum("total_revenue").alias("n")
).first()["n"] or 0

rfm_revenue = rfm.agg(
    F.sum("monetary").alias("n")
).first()["n"] or 0

record_check(
    "cross_table",
    "Seller revenue vs customer RFM monetary",
    0 if abs(seller_revenue - rfm_revenue) < 0.01 else 1
)

print("\nRevenue summary:")
print("Product revenue:", round(product_revenue, 2))
print("Seller revenue:", round(seller_revenue, 2))
print("Customer RFM monetary:", round(rfm_revenue, 2))

# --------------------------------------------------
# 10. FINAL AUDIT SUMMARY
# --------------------------------------------------

print("\n" + "=" * 75)
print("                 FINAL AUDIT SUMMARY")
print("=" * 75)

for table, check, failures, status in results:
    print(f"{status:8} | {table:22} | {check:48} | {failures}")

failed = sum(1 for _, _, failures, _ in results if failures > 0)

print("\nTotal checks:", len(results))
print("Checks requiring review:", failed)

if failed == 0:
    print("ALL GOLD QUALITY CHECKS PASSED!")
else:
    print("AUDIT FINISHED: REVIEW THE REPORTED ISSUES.")

spark.stop()
