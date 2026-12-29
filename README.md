# olist-ecommerce-data-engineering
End-to-end Olist e-commerce data engineering project using PySpark, AWS S3, ETL pipelines, and analytics.
# Olist E-commerce Data Engineering Project

An end-to-end e-commerce data engineering and analytics project built using **Python, PySpark, Apache Spark, AWS S3, Amazon Athena, and SQL**.

The project transforms raw Brazilian e-commerce data into structured Silver datasets and business-ready Gold analytical datasets using a Medallion Architecture.

## Project Overview

This project uses the Olist Brazilian E-commerce public dataset to build scalable ETL pipelines and generate business insights about customers, orders, products, sellers, reviews, and delivery performance.

**Key highlights**
- 26 PySpark ETL, analytics, and validation scripts.
- Bronze, Silver, and Gold data layers.
- Data cleaning, transformation, and validation.
- Customer RFM segmentation.
- Product and seller performance analytics.
- Delivery and review analysis.
- AWS S3 data storage and Athena querying.

## Architecture

```text
Olist Raw Dataset (CSV)
         |
         v
   Bronze Layer
     (AWS S3)
         |
         v
 PySpark ETL Processing
         |
         v
   Silver Layer
   (Cleaned Data)
         |
         v
 Gold Analytics Layer
         |
         +--------------------+
         |         |          |
         v         v          v
      Athena   Business    Analytical
               Insights     Reports
```

The pipeline follows the Medallion Architecture:

| Layer | Purpose |
|---|---|
| Bronze | Stores raw source datasets |
| Silver | Cleans, validates, and transforms data |
| Gold | Produces business-ready analytical datasets |

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python, SQL |
| Big Data | Apache Spark, PySpark |
| Cloud Storage | AWS S3 |
| Data Querying | Amazon Athena |
| Data Processing | ETL, Data Cleaning, Data Validation |
| Architecture | Medallion Architecture |
| Version Control | Git, GitHub |

## Dataset

The project uses the Olist Brazilian E-commerce public dataset.

Source: [Kaggle – Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

Source datasets include:
- Customers
- Orders
- Order Items
- Payments
- Reviews
- Products
- Sellers
- Geolocation
- Product Category Translation

## PySpark Pipeline

The repository contains 26 scripts organized into three main categories.

**1. Silver transformations and validation**
- Customer transformation
- Order transformation
- Order item transformation
- Payment transformation
- Review transformation
- Product transformation
- Seller transformation
- Geolocation transformation
- Category translation transformation

**2. Gold analytics**
- Order Summary
- Monthly Sales Analysis
- Product Performance
- Customer RFM Analysis
- Delivery Performance
- Seller Performance
- Review Analysis
- 43 SQL analytical queries

**3. Data validation**
- Silver dataset validation
- Gold dataset validation
- Record count and duplicate checks
- Schema and output validation

## Gold Analytical Datasets

| Dataset | Business purpose |
|---|---|
| order_summary | Order-level analysis |
| sales_by_month | Monthly sales trends |
| product_performance | Product revenue and sales |
| customer_rfm | Customer segmentation |
| delivery_performance | Delivery performance |
| seller_performance | Seller revenue analysis |
| review_analysis | Customer review insights |

## AWS Data Storage

The processed data is stored in Amazon S3.

```text
s3://customerdatabuckets/
│
├── RAW/Bronze/OLIST/
│
├── Silver/OLIST/
│
└── Gold/OLIST/
```

Amazon Athena is used to query the Bronze and Gold datasets using SQL.

## Project Structure

```text
olist-ecommerce-data-engineering/
│
├── config/
│   ├── __init__.py
│   └── project_config.py
│
├── scripts/
│   ├── 01_customers_to_silver.py
│   ├── 02_validate_customers.py
│   ├── ...
│   ├── 22_run_all_analytics.py
│   ├── ...
│   └── 26_validate_all_gold.py
│
├── .gitignore
└── README.md
```

## Execution Configuration

The shared configuration supports local Docker Spark execution and AWS S3 storage.

**Local execution:**

```powershell
python -c "from config.project_config import RAW_BASE, SILVER_BASE, GOLD_BASE; print(RAW_BASE, SILVER_BASE, GOLD_BASE)"
```

**
