# Olist E-Commerce Lakehouse
## Data Quality and Validation Report

**Project:** Olist E-Commerce Data Engineering Lakehouse  
**Validation date:** 01 January 2027  
**Execution environment:** Local Apache Spark 3.5.6 using Docker  
**Architecture:** Medallion (Bronze, Silver, Gold)

---

## 1. Silver Layer Validation

All nine Silver datasets were transformed and their validation scripts executed.

| Dataset | Records | Validation |
|---|---:|---|
| Customers | 99,441 | PASS |
| Orders | 99,441 | PASS |
| Order Items | 112,650 | PASS |
| Payments | 103,884 | PASS |
| Reviews | 99,224 | PASS |
| Products | 32,951 | PASS WITH EXCEPTIONS |
| Sellers | 3,095 | PASS |
| Category Translation | 71 | PASS |
| Geolocation | 738,332 | PASS |

### Silver observations

- No duplicate primary or composite keys were found in the validated datasets.
- Orders contain some missing approval and delivery timestamps.
- Reviews contain 3,852 missing creation timestamps and 3,852 missing answer timestamps.
- Four product records contain zero product weight.
- These records were retained rather than silently deleted or assigned invented values.

---

## 2. Gold Layer Validation

Seven Gold analytical datasets were generated and validated.

| Gold dataset | Records |
|---|---:|
| Order Summary | 99,441 |
| Sales by Month | 23 |
| Product Performance | 32,951 |
| Customer RFM | 93,358 |
| Delivery Performance | 96,470 |
| Seller Performance | 2,970 |
| Review Analysis | 99,224 |

### Key analytical results

- Total product revenue across all order statuses: 13,591,643.70
- Delivered-order item revenue: 13,221,498.11
- Delivered seller revenue: 13,221,498.11
- Customer RFM monetary total: 13,221,498.11
- Total units sold in Product Performance: 112,650
- Average review score: 4.09
- Average actual delivery duration: 12.5 days
- Average delivery delay: -11.88 days
- Monthly sales reporting period: 23 months

---

## 3. Revenue Reconciliation

Revenue was independently reconciled between Silver and Gold datasets.

| Comparison | Revenue | Difference |
|---|---:|---:|
| Silver all-order items vs Product Gold | 13,591,643.70 | 0.00 |
| Silver delivered items vs Seller Gold | 13,221,498.11 | 0.00 |
| Silver delivered items vs Customer RFM | 13,221,498.11 | 0.00 |
| Seller Gold vs Customer RFM | 13,221,498.11 | 0.00 |

**Result:** All four reconciliation checks passed.

Note: Product Performance includes all order statuses, whereas Seller Performance and Customer RFM use delivered orders.

---

## 4. Known Data Quality Exceptions

The final Gold quality audit completed 64 checks with zero checks requiring review. Both known source-data conditions are informational observations, not audit failures.

### Exception 1: Missing September 2016 payment aggregate

Investigation of September 2016 delivered orders returned:

| Metric | Result |
|---|---:|
| Delivered orders | 1 |
| Orders with missing payment | 1 |
| Item revenue | 134.97 |
| Freight total | 8.49 |
| Recorded payments | NULL |

The monthly recorded payment aggregate is NULL because the only delivered order in this month has no matched payment aggregate in the Gold order summary.

**Treatment:** Preserve NULL and investigate the source payment records if required. Do not automatically replace it with zero.

### Exception 2: Invalid product weights

Four product records have `product_weight_g = 0`.

| Product ID | Weight (g) |
|---|---:|
| e673e90efa65a5409ff4196c038bb5af | 0 |
| 81781c0fed9fe1ad6e8c81fca1e1cb08 | 0 |
| 36ba42dd187055e1fbe943b2d11430ca | 0 |
| 8038040ee2a71048d4bdbbdc985b69ab | 0 |

Their other inspected product dimensions are positive.

**Treatment:** Retain the products and document the source-data issue. Do not invent replacement weights.

---

## 5. Validation Summary

| Validation area | Result |
|---|---|
| Silver transformations | Completed |
| Silver validation scripts | Completed |
| Gold transformations | Completed |
| Gold table validation | Completed |
| Revenue reconciliation | Passed |
| Final Gold quality audit | 64 checks, 0 requiring review |
| Known exceptions investigated | Completed |

The two known source-data conditions are informational observations, not Spark execution failures.

---

## 6. Execution Scope and Limitations

- Project transformations and validation scripts were executed using Docker-based Apache Spark.
- AWS S3 contains the project's RAW, Silver, and Gold outputs; their inventories were verified.
- A downloaded snapshot of the AWS Gold outputs was independently audited locally and passed all 64 checks with zero checks requiring review.
- CodeBuild execution status has not been independently verified.
- Source-data exceptions have been retained transparently for downstream analysis.

---

## Conclusion

The Olist Lakehouse Silver and Gold processing stages have completed successfully.

Primary-key integrity, analytical dataset generation, and revenue reconciliation were validated. The final Gold quality audit completed 64 checks with zero checks requiring review.

The AWS S3 RAW, Silver, and Gold outputs were verified. The downloaded AWS Gold snapshot independently passed all 64 quality checks.

Two known source-data conditions remain documented: one NULL September 2016 payment aggregate and four product records with zero recorded weight. These conditions are retained as informational observations without inventing or silently modifying source values.

CodeBuild execution status remains unverified. The project is ready for final documentation review and repository finalization.
