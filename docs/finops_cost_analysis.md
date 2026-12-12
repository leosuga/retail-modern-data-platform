# FinOps & Cloud Cost Analysis — BigQuery Optimization Model

This document details the FinOps engineering decisions embedded in `retail-modern-data-platform` and provides transparent cost modeling under **Google BigQuery On-Demand Pricing (`$6.25 per TiB` scanned, with the first `1 TiB/month` free)**.

---

## 1. Cost Drivers in Naive Retail Data Warehouses

Common anti-patterns observed in legacy retail analytics environments:
1. **Unpartitioned Full Table Scans:** Daily BI refreshes and ad-hoc analyst queries scan 100% of multi-year order history even when reporting on the last 30 days.
2. **Full-Table Daily Rebuilds:** Recomputing `fct_sales` and `fct_inventory_daily` from scratch every morning instead of incremental `MERGE` over a 3-day lookback window.
3. **Uncontrolled `SELECT *`:** Wide denormalized tables queried without column pruning or `require_partition_filter`.

---

## 2. Implemented FinOps Controls

| Control | Implementation Location | Mechanism |
| :--- | :--- | :--- |
| **Daily Partitioning** | `fct_sales_omnicanal.sqlx` (`partitionBy: "order_date"`) | Prunes storage blocks outside the queried date window. |
| **Multi-Key Clustering** | `clusterBy: ["store_id", "product_id"]` | Sorts data blocks by store and SKU for selective store/category filtering. |
| **Incremental `MERGE`** | Dataform `type: "incremental"` + dbt `materialized='incremental'` | Processes only a rolling 3-day lookback window (`uniqueKey` prevents duplicates). |
| **Partition Filter Guard** | `requirePartitionFilter: true` (BigQuery config) | Blocks accidental full-history scans before query execution. |

---

## 3. Analytical Cost Projection (30-Day Query Workload, 3 Years of History)

Consider a typical executive analytics workload: **100 queries/day** (BI incremental refresh + analyst exploration + executive slicing by store/SKU) filtering the **last 30 days** out of **1,095 days (3 years)** of retail history.

*Assumptions (documented analytical projection):*
- Naive unpartitioned scan = `100%` of table per query.
- Partitioned (`30 / 1,095` days = `2.74%`) + clustered pruning on store/SKU subsets (conservatively modeled at `5%` effective bytes scanned vs. unpartitioned baseline, i.e., **~95% scan reduction** for 30-day targeted queries; `2.74%` even without cluster pruning).

| Warehouse Scale (3-Yr Cold/Warm History) | Unoptimized Monthly Scan (3,000 queries) | Unoptimized Monthly Cost (`$6.25/TiB`) | Optimized Monthly Scan (5% effective) | Optimized Monthly Cost (`$6.25/TiB`) | Monthly Savings |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **10 GB** *(Portfolio / SMB)* | 29.3 TiB | ~$176.88 *(after 1 TiB free)* | **1.46 TiB** | **~$2.88** *(after 1 TiB free)* | **~98%** |
| **1 TB** *(Mid-Market Retailer)* | 3,000 TiB | $18,743.75 | **150 TiB** | **$931.25** | **~$17,812 / mo** |
| **10 TB** *(Enterprise Chain)* | 30,000 TiB | $187,493.75 | **1,500 TiB** | **$9,368.75** | **~$178,125 / mo** |

> **Key Takeaway for Stakeholders:** Even at **10 GB** (typical Brazilian mid-sized retail ERP footprint), partitioning + clustering keeps BigQuery comfortably near the `1 TiB/month` free tier. At **1 TB+**, neglecting physical layout and incremental `MERGE` turns analytics into a five-figure monthly cloud bill.

---

## 4. Incremental Build Savings (`MERGE` vs. Full Refresh)

| Build Strategy (Daily Run on 3-Yr History) | Data Scanned per Daily Build | Monthly Build Scan (30 runs) |
| :--- | :--- | :--- |
| Full Refresh (`CREATE OR REPLACE TABLE`) | 100% of Bronze/Silver history | 30× full dataset |
| Rolling 3-Day Incremental `MERGE` (`3 / 1,095` days) | **~0.27% of history** | **~0.08× full dataset (>99% build reduction)** |
