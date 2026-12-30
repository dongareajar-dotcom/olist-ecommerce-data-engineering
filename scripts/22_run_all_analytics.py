import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from config.project_config import SILVER_BASE, GOLD_BASE
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Olist-Complete-SQL-Analytics").getOrCreate()



# ============================================================
# 1. REGISTER SILVER AND GOLD DATASETS AS TEMPORARY SQL TABLES
# ============================================================

silver_tables = [
    "customers",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "products",
    "sellers",
    "geolocation",
    "category_translation"
]

gold_tables = [
    "order_summary",
    "sales_by_month",
    "product_performance",
    "customer_rfm"
]

for table in silver_tables:
    path = f"{SILVER_BASE}/{table}"
    spark.read.parquet(path).createOrReplaceTempView(f"silver_{table}")
    print(f"Registered Silver: {table}")

for table in gold_tables:
    path = f"{GOLD_BASE}/{table}"
    spark.read.parquet(path).createOrReplaceTempView(f"gold_{table}")
    print(f"Registered Gold: {table}")


# ============================================================
# 2. SQL ANALYTICS AND DATA QUALITY QUERIES
# ============================================================

queries = [

    # --------------------------------------------------------
    # A. SILVER DATASET COUNTS
    # --------------------------------------------------------

    ("01 - CUSTOMER COUNT", """
        SELECT COUNT(*) AS total_customers
        FROM silver_customers
    """),

    ("02 - ORDER COUNT", """
        SELECT COUNT(*) AS total_orders
        FROM silver_orders
    """),

    ("03 - ORDER ITEM COUNT", """
        SELECT COUNT(*) AS total_order_items
        FROM silver_order_items
    """),

    ("04 - PAYMENT COUNT", """
        SELECT COUNT(*) AS total_payments
        FROM silver_order_payments
    """),

    ("05 - REVIEW COUNT", """
        SELECT COUNT(*) AS total_reviews
        FROM silver_order_reviews
    """),

    ("06 - PRODUCT COUNT", """
        SELECT COUNT(*) AS total_products
        FROM silver_products
    """),

    ("07 - SELLER COUNT", """
        SELECT COUNT(*) AS total_sellers
        FROM silver_sellers
    """),

    ("08 - GEOLOCATION COUNT", """
        SELECT COUNT(*) AS total_geolocation_records
        FROM silver_geolocation
    """),

    # --------------------------------------------------------
    # B. DATA QUALITY CHECKS
    # --------------------------------------------------------

    ("09 - DUPLICATE CUSTOMERS", """
        SELECT customer_id, COUNT(*) AS duplicate_count
        FROM silver_customers
        GROUP BY customer_id
        HAVING COUNT(*) > 1
    """),

    ("10 - DUPLICATE ORDERS", """
        SELECT order_id, COUNT(*) AS duplicate_count
        FROM silver_orders
        GROUP BY order_id
        HAVING COUNT(*) > 1
    """),

    ("11 - DUPLICATE ORDER ITEMS", """
        SELECT order_id, order_item_id, COUNT(*) AS duplicate_count
        FROM silver_order_items
        GROUP BY order_id, order_item_id
        HAVING COUNT(*) > 1
    """),

    ("12 - MISSING CUSTOMER IDS", """
        SELECT COUNT(*) AS missing_customer_ids
        FROM silver_customers
        WHERE customer_id IS NULL OR TRIM(customer_id) = ''
    """),

    ("13 - MISSING ORDER IDS", """
        SELECT COUNT(*) AS missing_order_ids
        FROM silver_orders
        WHERE order_id IS NULL OR TRIM(order_id) = ''
    """),

    ("14 - INVALID REVIEW SCORES", """
        SELECT *
        FROM silver_order_reviews
        WHERE review_score < 1 OR review_score > 5
    """),

    ("15 - NEGATIVE PRODUCT PRICES", """
        SELECT *
        FROM silver_order_items
        WHERE price < 0
    """),

    ("16 - NEGATIVE FREIGHT VALUES", """
        SELECT *
        FROM silver_order_items
        WHERE freight_value < 0
    """),

    # --------------------------------------------------------
    # C. ORDER ANALYSIS
    # --------------------------------------------------------

    ("17 - ORDER STATUS DISTRIBUTION", """
        SELECT
            order_status,
            COUNT(*) AS total_orders
        FROM silver_orders
        GROUP BY order_status
        ORDER BY total_orders DESC
    """),

    ("18 - MONTHLY ORDER TRENDS", """
        SELECT
            DATE_FORMAT(order_purchase_timestamp, 'yyyy-MM') AS order_month,
            COUNT(*) AS total_orders
        FROM silver_orders
        WHERE order_purchase_timestamp IS NOT NULL
        GROUP BY DATE_FORMAT(order_purchase_timestamp, 'yyyy-MM')
        ORDER BY order_month
    """),

    ("19 - DELIVERED ORDER COUNT", """
        SELECT COUNT(*) AS delivered_orders
        FROM silver_orders
        WHERE order_status = 'delivered'
    """),

    # --------------------------------------------------------
    # D. CUSTOMER ANALYSIS
    # --------------------------------------------------------

    ("20 - CUSTOMERS BY STATE", """
        SELECT
            customer_state,
            COUNT(*) AS total_customers
        FROM silver_customers
        GROUP BY customer_state
        ORDER BY total_customers DESC
    """),

    ("21 - CUSTOMERS BY CITY", """
        SELECT
            customer_city,
            customer_state,
            COUNT(*) AS total_customers
        FROM silver_customers
        GROUP BY customer_city, customer_state
        ORDER BY total_customers DESC
        LIMIT 20
    """),

    ("22 - REPEAT CUSTOMER ANALYSIS", """
        SELECT
            CASE
                WHEN order_count = 1 THEN 'One-time Customer'
                WHEN order_count BETWEEN 2 AND 3 THEN 'Repeat Customer'
                ELSE 'Frequent Customer'
            END AS customer_type,
            COUNT(*) AS total_customers
        FROM (
            SELECT
                customer_id,
                COUNT(DISTINCT order_id) AS order_count
            FROM silver_orders
            WHERE order_status = 'delivered'
            GROUP BY customer_id
        ) customer_orders
        GROUP BY 1
        ORDER BY total_customers DESC
    """),

    # --------------------------------------------------------
    # E. SALES AND REVENUE ANALYSIS
    # --------------------------------------------------------

    ("23 - OVERALL DELIVERED SALES", """
        SELECT
            COUNT(DISTINCT o.order_id) AS total_orders,
            COUNT(DISTINCT o.customer_id) AS total_customers,
            ROUND(SUM(i.price), 2) AS total_item_revenue,
            ROUND(SUM(i.freight_value), 2) AS total_freight
        FROM silver_orders o
        JOIN silver_order_items i
            ON o.order_id = i.order_id
        WHERE o.order_status = 'delivered'
    """),

    ("24 - MONTHLY SALES REVENUE", """
        SELECT
            DATE_FORMAT(o.order_purchase_timestamp, 'yyyy-MM') AS order_month,
            COUNT(DISTINCT o.order_id) AS total_orders,
            ROUND(SUM(i.price), 2) AS item_revenue,
            ROUND(SUM(i.freight_value), 2) AS freight_revenue
        FROM silver_orders o
        JOIN silver_order_items i
            ON o.order_id = i.order_id
        WHERE o.order_status = 'delivered'
          AND o.order_purchase_timestamp IS NOT NULL
        GROUP BY DATE_FORMAT(o.order_purchase_timestamp, 'yyyy-MM')
        ORDER BY order_month
    """),

    ("25 - REVENUE BY CUSTOMER STATE", """
        SELECT
            c.customer_state,
            COUNT(DISTINCT o.order_id) AS total_orders,
            ROUND(SUM(i.price), 2) AS total_revenue
        FROM silver_orders o
        JOIN silver_customers c
            ON o.customer_id = c.customer_id
        JOIN silver_order_items i
            ON o.order_id = i.order_id
        WHERE o.order_status = 'delivered'
        GROUP BY c.customer_state
        ORDER BY total_revenue DESC
    """),

    # --------------------------------------------------------
    # F. PRODUCT ANALYSIS
    # --------------------------------------------------------

    ("26 - TOP 10 PRODUCTS BY UNITS SOLD", """
        SELECT
            product_id,
            units_sold,
            unique_orders,
            total_product_revenue
        FROM gold_product_performance
        ORDER BY units_sold DESC
        LIMIT 10
    """),

    ("27 - TOP 10 PRODUCTS BY REVENUE", """
        SELECT
            product_id,
            product_category_name_english,
            units_sold,
            total_product_revenue
        FROM gold_product_performance
        ORDER BY total_product_revenue DESC
        LIMIT 10
    """),

    ("28 - CATEGORY PERFORMANCE", """
        SELECT
            product_category_name_english,
            SUM(units_sold) AS total_units,
            COUNT(DISTINCT product_id) AS total_products,
            ROUND(SUM(total_product_revenue), 2) AS category_revenue
        FROM gold_product_performance
        GROUP BY product_category_name_english
        ORDER BY category_revenue DESC
    """),

    # --------------------------------------------------------
    # G. PAYMENT ANALYSIS
    # --------------------------------------------------------

    ("29 - PAYMENT METHOD DISTRIBUTION", """
        SELECT
            payment_type,
            COUNT(*) AS total_transactions,
            ROUND(SUM(payment_value), 2) AS total_payment
        FROM silver_order_payments
        GROUP BY payment_type
        ORDER BY total_transactions DESC
    """),

    ("30 - PAYMENT METHOD CONTRIBUTION", """
        SELECT
            payment_type,
            ROUND(SUM(payment_value), 2) AS total_payment,
            ROUND(
                100.0 * SUM(payment_value) /
                SUM(SUM(payment_value)) OVER (),
                2
            ) AS payment_percentage
        FROM silver_order_payments
        GROUP BY payment_type
        ORDER BY total_payment DESC
    """),

    # --------------------------------------------------------
    # H. DELIVERY ANALYSIS
    # --------------------------------------------------------

    ("31 - AVERAGE DELIVERY DAYS", """
        SELECT
            ROUND(
                AVG(
                    DATEDIFF(
                        TO_DATE(order_delivered_customer_date),
                        TO_DATE(order_purchase_timestamp)
                    )
                ), 2
            ) AS average_delivery_days
        FROM silver_orders
        WHERE order_status = 'delivered'
          AND order_delivered_customer_date IS NOT NULL
          AND order_purchase_timestamp IS NOT NULL
    """),

    ("32 - LATE VS ON-TIME DELIVERY", """
        SELECT
            CASE
                WHEN order_delivered_customer_date >
                     order_estimated_delivery_date
                THEN 'Late'
                ELSE 'On Time'
            END AS delivery_status,
            COUNT(*) AS total_orders
        FROM silver_orders
        WHERE order_status = 'delivered'
          AND order_delivered_customer_date IS NOT NULL
          AND order_estimated_delivery_date IS NOT NULL
        GROUP BY 1
    """),

    # --------------------------------------------------------
    # I. REVIEW ANALYSIS
    # --------------------------------------------------------

    ("33 - REVIEW SCORE DISTRIBUTION", """
        SELECT
            review_score,
            COUNT(*) AS total_reviews
        FROM silver_order_reviews
        GROUP BY review_score
        ORDER BY review_score
    """),

    ("34 - AVERAGE REVIEW SCORE", """
        SELECT
            ROUND(AVG(review_score), 2) AS average_review_score,
            COUNT(*) AS total_reviews
        FROM silver_order_reviews
    """),

    ("35 - REVIEW SCORE BY PRODUCT CATEGORY", """
        SELECT
            ct.product_category_name_english,
            ROUND(AVG(r.review_score), 2) AS average_review_score,
            COUNT(DISTINCT r.review_id) AS total_reviews
        FROM silver_order_reviews r
        JOIN silver_order_items i
            ON r.order_id = i.order_id
        JOIN silver_products p
            ON i.product_id = p.product_id
        LEFT JOIN silver_category_translation ct
            ON p.product_category_name = ct.product_category_name
        GROUP BY ct.product_category_name_english
        ORDER BY average_review_score DESC
    """),

    # --------------------------------------------------------
    # J. SELLER ANALYSIS
    # --------------------------------------------------------

    ("36 - TOP 10 SELLERS BY REVENUE", """
        SELECT
            s.seller_id,
            s.seller_city,
            s.seller_state,
            COUNT(DISTINCT i.order_id) AS total_orders,
            COUNT(*) AS units_sold,
            ROUND(SUM(i.price), 2) AS total_revenue
        FROM silver_order_items i
        JOIN silver_sellers s
            ON i.seller_id = s.seller_id
        JOIN silver_orders o
            ON i.order_id = o.order_id
        WHERE o.order_status = 'delivered'
        GROUP BY s.seller_id, s.seller_city, s.seller_state
        ORDER BY total_revenue DESC
        LIMIT 10
    """),

    # --------------------------------------------------------
    # K. GOLD TABLE ANALYSIS AND VALIDATION
    # --------------------------------------------------------

    ("37 - GOLD ORDER SUMMARY KPIS", """
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT order_id) AS unique_orders,
            ROUND(SUM(item_total), 2) AS total_item_revenue,
            ROUND(SUM(freight_total), 2) AS total_freight,
            ROUND(AVG(average_review_score), 2) AS average_review_score
        FROM gold_order_summary
    """),

    ("38 - GOLD ORDER SUMMARY DUPLICATES", """
        SELECT order_id, COUNT(*) AS duplicate_count
        FROM gold_order_summary
        GROUP BY order_id
        HAVING COUNT(*) > 1
    """),

    ("39 - GOLD MONTHLY SALES", """
        SELECT *
        FROM gold_sales_by_month
        ORDER BY order_year_month
    """),

    ("40 - GOLD PRODUCT PERFORMANCE VALIDATION", """
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT product_id) AS unique_products,
            SUM(units_sold) AS total_units_sold,
            ROUND(SUM(total_product_revenue), 2) AS total_product_revenue
        FROM gold_product_performance
    """),

    ("41 - GOLD CUSTOMER RFM SEGMENTS", """
        SELECT
            customer_segment,
            COUNT(*) AS total_customers,
            ROUND(AVG(frequency), 2) AS average_frequency,
            ROUND(AVG(monetary), 2) AS average_monetary
        FROM gold_customer_rfm
        GROUP BY customer_segment
        ORDER BY total_customers DESC
    """),

    ("42 - TOP 10 CUSTOMERS BY MONETARY VALUE", """
        SELECT
            customer_id,
            customer_city,
            customer_state,
            frequency,
            recency_days,
            monetary,
            customer_segment
        FROM gold_customer_rfm
        ORDER BY monetary DESC
        LIMIT 10
    """),

    ("43 - GOLD RFM VALIDATION", """
        SELECT
            COUNT(*) AS total_customers,
            COUNT(DISTINCT customer_id) AS unique_customers,
            MIN(recency_days) AS minimum_recency,
            MAX(recency_days) AS maximum_recency,
            ROUND(SUM(monetary), 2) AS total_monetary
        FROM gold_customer_rfm
    """)
]


# ============================================================
# 3. EXECUTE ALL QUERIES
# ============================================================

print("\n")
print("=" * 75)
print("       OLIST E-COMMERCE CUSTOMER ANALYTICS - SQL REPORT")
print("=" * 75)

failed_queries = []

for title, query in queries:
    print("\n")
    print("=" * 75)
    print(title)
    print("=" * 75)

    try:
        result = spark.sql(query)
        result.show(30, truncate=False)
    except Exception as error:
        print("QUERY FAILED:", title)
        print(str(error)[:1500])
        failed_queries.append(title)

print("\n")
print("=" * 75)
print("OLIST ANALYTICS EXECUTION SUMMARY")
print("Total queries:", len(queries))
print("Successful queries:", len(queries) - len(failed_queries))
print("Failed queries:", len(failed_queries))

if failed_queries:
    print("\nFailed query names:")
    for title in failed_queries:
        print("-", title)

    spark.stop()
    raise RuntimeError("One or more analytics queries failed.")

print("ALL ANALYTICS QUERIES EXECUTED SUCCESSFULLY")
print("=" * 75)

spark.stop()

