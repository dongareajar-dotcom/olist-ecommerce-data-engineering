# Olist E-Commerce Data Engineering Lakehouse

An end-to-end e-commerce data engineering project built using Python, PySpark, Apache Spark, and Spark SQL. The project processes the Brazilian Olist E-Commerce dataset using a Medallion Architecture.

## Project Status

- Local Docker Spark execution: Completed
- Silver datasets transformed and validated: 9
- Gold analytical tables: 7
- Gold quality audit: 64 checks (0 requiring review)
- Spark SQL analytics: 43 queries (43 successful, 0 failed)
- AWS deployment: Planned; not yet deployed or verified

## Architecture

```text
Olist CSV Dataset
       |
       v
  BRONZE LAYER
    Raw data
       |
       v
  SILVER LAYER
 PySpark cleaning,
 transformation and
    validation
       |
       v
   GOLD LAYER
 Business-ready
 analytical tables
       |
       v
  SPARK SQL
 43 analytical queries
```

## Technology Stack

| Category | Technology |
|---|---|
| Programming | Python |
| Big Data | Apache Spark, PySpark |
| Querying | Spark SQL |
| Storage | Parquet |
| Architecture | Medallion Architecture |
| Local Environment | Docker Desktop |
| Planned Cloud Extension | AWS S3, AWS Glue, Amazon Athena |

## Dataset

Source: [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The dataset contains customers, orders, order items, payments, reviews, products, sellers, geolocation, and product category translations.

## Silver Layer

Nine datasets were transformed and validated:

1. Customers
2. Orders
3. Order Items
4. Payments
5. Reviews
6. Products
7. Sellers
8. Category Translation
9. Geolocation

Processing includes schema handling, data cleaning, duplicate checks, null checks, validation, and Parquet output.

## Gold Layer

Seven business-oriented analytical tables were created:

| Table | Purpose |
|---|---|
| order_summary | Order-level business metrics |
| sales_by_month | Monthly sales and revenue trends |
| product_performance | Product sales and revenue |
| customer_rfm | Customer Recency, Frequency, Monetary analysis |
| delivery_performance | Delivery duration and delays |
| seller_performance | Seller sales and revenue |
| review_analysis | Review scores and sentiment analysis |

## Data Quality

The final Gold quality audit completed 64 checks:

- 64 checks passed
- 0 checks requiring review
- 0 execution errors

The two documented informational observations are:

1. September 2016 has a NULL payment aggregate for its single delivered order.
2. Four product records have zero product weight.

These exceptions were retained and documented rather than silently modified.

Detailed results: [Data Quality Report](docs/DATA_QUALITY_REPORT.md)

## Analytics Results

The analytics runner executed 43 Spark SQL queries successfully.

| Metric | Result |
|---|---:|
| Total queries | 43 |
| Successful queries | 43 |
| Failed queries | 0 |
| RFM customers | 93,358 |
| Delivered seller revenue | 13,221,498.11 |

Revenue reconciliation differences were zero between the compared Silver and Gold metrics.

## Project Structure

```text
olist-project/
├── config/
├── raw/
├── silver/
├── gold/
├── scripts/
├── docs/
│   └── DATA_QUALITY_REPORT.md
├── requirements.txt
├── buildspec.yml
├── .gitignore
└── README.md
```

The scripts directory contains Silver transformations and validators, Gold transformations, analytics, validation, and diagnostic scripts.

## Local Execution

Requirements:

- Windows 10/11
- Docker Desktop
- Running Spark 3.5.6 master and worker containers
- Python 3
- PowerShell

Example Silver transformation:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  /opt/spark/work-dir/olist-project/scripts/01_customers_to_silver.py
```

Run all 43 SQL analytics queries:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  /opt/spark/work-dir/olist-project/scripts/22_run_all_analytics.py
```

Expected summary:

```text
Total
