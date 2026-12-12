# System Architecture — Omnichannel Retail Modern Data Platform

![End-to-End Medallion Lineage DAG](assets/lineage_dag.svg)

---

## 1. Architectural Principles

This platform is designed around four production data engineering invariants:

1. **Deterministic & Idempotent Ingestion:** Every Bronze load validates records against strict `Pydantic v2` schemas (`extra="forbid"`) before persisting raw batches (`data/bronze/`). Re-running the pipeline with the same seed produces byte-identical outputs.
2. **Medallion Layer Separation (`Bronze → Silver → Gold`):**
   - **Bronze:** Raw immutable operational feeds (POS/e-commerce orders, supplier purchase orders, product CMV revisions, daily store/SKU inventory snapshots).
   - **Silver:** Deduplication (`QUALIFY ROW_NUMBER()`), explicit financial revenue recognition flags, and temporal SCD Type 2 windows.
   - **Gold:** Conformed Kimball Star Schema (`3 Facts + 5 Dimensions`) shared consistently across **Dataform (SQLX)**, **dbt Core (SQL/YAML)**, and the zero-credential **SQLite local execution engine**.
3. **Point-in-Time Financial Integrity:** Historical gross margin is computed using SCD Type 2 cost versioning (`order_date BETWEEN effective_from AND COALESCE(effective_to, '9999-12-31')`), eliminating silent retroactive margin distortion.
4. **FinOps by Default:** Every BigQuery fact table enforces daily partitioning, `(store_id, product_id)` / `(supplier_id, product_id)` clustering, `require_partition_filter = true`, and rolling 3-day incremental `MERGE` windows ([FinOps Analysis](finops_cost_analysis.md)).

---

## 2. Gold Star Schema Data Contracts (Grain & Keys)

### Fact Tables (3)

| Fact Table | Grain (1 Row Per) | Primary Key | Partition / Cluster (BigQuery) | Core Business Metrics |
| :--- | :--- | :--- | :--- | :--- |
| `fct_sales_omnicanal` | Order line item | `(order_id, order_item_seq)` | `order_date` / `(store_id, product_id)` | Gross Captured, Canceled/Returned, Discount, Tax, Net Invoiced, SCD2 COGS & Gross Margin |
| `fct_inventory_daily` | Store × SKU × Day | `(snapshot_date, store_id, product_id)` | `snapshot_date` / `(store_id, product_id)` | Stock Qty, Days of Supply, Stockout (Curve A 7d Lost Revenue), Overstock Capital, Phantom Inventory |
| `fct_sell_in_purchases` | Supplier delivery line | `delivery_id` | `delivery_date` / `(supplier_id, product_id)` | Ordered vs. Received Qty, Shortage R$, Fill Rate %, Lead Time, Delay Days, OTIF Flag |

### Conformed Dimension Tables (5)

| Dimension Table | Type | Primary Key | Role in Analytics & BI |
| :--- | :--- | :--- | :--- |
| `dim_product_scd2` | SCD Type 2 | `product_version_sk` | Historical CMV replacement cost, list price, ABC curve, category |
| `dim_store` | Type 1 | `store_id` | 45 physical stores, e-commerce channel, 3 DCs, `same_store_eligible` (SSS) |
| `dim_supplier` | Type 1 | `supplier_id` | 12 industrial suppliers, contractual SLA lead time, payment terms (PMP) |
| `dim_customer_rfm` | Derived Snapshot | `customer_id` | Recency, frequency, net monetary value, primary channel, RFM segment |
| `dim_date_retail` | Calendar | `date_key` | Fiscal quarter, 4-5-4 NRF week proxy, weekend flag, promotional week flag |

---

## 3. Data Flow Diagram (Mermaid)

```mermaid
flowchart LR
    subgraph SRC["1. Hybrid Sources & Ingestion"]
        OL["Olist Dataset (CC BY-NC-SA 4.0)"]
        GEN["Deterministic Retail Gen (seed=42)"]
        PY["Pydantic v2 Validator (extra=forbid)"]
        OL --> PY
        GEN --> PY
    end

    subgraph SIL["2. Silver / Staging"]
        STG["stg_orders (Dedup + Financial Flag)"]
        SCD["int_dim_product_scd2 (CMV History)"]
    end

    subgraph GLD["3. Gold Star Schema (Dataform + dbt)"]
        DIMS["5 Conformed Dims<br/>product_scd2 | store | supplier | customer_rfm | date_retail"]
        F1["fct_sales_omnicanal"]
        F2["fct_inventory_daily"]
        F3["fct_sell_in_purchases"]
    end

    subgraph OUT["4. Serving, FinOps & Quality"]
        EXP["data/gold/*.csv (+parquet)<br/>P0.2 Fabric / Power BI Handoff"]
        BQ["BigQuery FinOps Benchmarks"]
        DQ["13 Automated DQ Assertions"]
    end

    PY --> STG & SCD
    STG --> F1
    SCD --> F1 & F2 & F3
    DIMS --> F1 & F2 & F3
    F1 & F2 & F3 --> EXP & BQ & DQ
```

---

## 4. Security, Privacy (LGPD) & Governance

- **Zero PII in Portfolio Data:** All customer identifiers use opaque surrogate tokens (`CUST-XXXXX`) with no names, CPFs, emails, or addresses stored in Bronze, Silver, or Gold.
- **Production BigQuery Hardening Path:**
  - Apply `SHA256` salted hashing on natural customer identifiers at ingestion before landing in `retail_bronze`.
  - Attach **BigQuery Policy Tags (Column-Level Access Control)** on sensitive cost/supplier negotiation columns (`unit_cost_brl`, `historical_cogs_brl`) so commercial store managers only access authorized margin tiers while Finance retains full P&L visibility.
- **Incremental `MERGE` Safety:** Rolling 3-day lookback windows ensure late-arriving store POS transmissions and return authorizations update cleanly without full-table rebuilds.
- **Automated Quality Gate:** Every CI run executes `ruff`, `pytest`, and 13 SQL Data Quality assertions checking primary key uniqueness, referential integrity across all 3 facts and 5 dimensions, non-overlapping SCD2 windows, and exact `R$ 0.00` P&L reconciliation.
