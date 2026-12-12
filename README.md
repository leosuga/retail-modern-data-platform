# Retail Modern Data Platform & Analytics Engineering

[![CI — Retail Modern Data Platform](https://github.com/leosuga/retail-modern-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/leosuga/retail-modern-data-platform/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![BigQuery + Dataform + dbt](https://img.shields.io/badge/Stack-BigQuery_%7C_Dataform_%7C_dbt-4285F4)](transform/)

> **Português (BR):** [Leia a versão em Português (`README.pt-br.md`)](README.pt-br.md)

An end-to-end **Omnichannel Retail Analytics Engineering** platform engineered to solve three chronic financial and operational failures in multi-store retail:
1. **Commercial vs. Financial Revenue Divergence:** Reconciles *Gross Captured Revenue (POS/E-Commerce)* against *Net Invoiced Revenue (Finance)* by systematically isolating cancellations, returns, promotional discounts, freight, and taxes.
2. **Historical Gross Margin Distortion:** Implements **Slowly Changing Dimension Type 2 (SCD2)** on product replacement cost (CMV) so supplier cost updates never overwrite past profitability.
3. **Uncontrolled Cloud Query Costs:** Implements BigQuery **time-unit partitioning**, **multi-column clustering (`store_id`, `product_id`)**, and **rolling 3-day incremental `MERGE`** patterns ([FinOps Cost Analysis](docs/finops_cost_analysis.md)).

---

## Architecture Overview & Lineage DAG

![Retail Modern Data Platform Lineage DAG](docs/assets/lineage_dag.svg)

Full technical specification, grain contracts, and LGPD governance: [System Architecture (`docs/architecture.md`)](docs/architecture.md).

---

## Verified Local Pipeline Output (`seed=42`, 180 Days)

| Domain | Measured Metric | Verified Output |
| :--- | :--- | :--- |
| **Gold Star Schema** | 3 Facts + 5 Conformed Dimensions | `8,063` sales items · `12,600` inventory snapshots · `540` sell-in deliveries · `49` stores/DCs · `12` suppliers · `140` SCD2 SKU versions · `1,368` RFM customers · `180` retail dates |
| **P&L Reconciliation** | Gross Captured → Net Invoiced Revenue | `R$ 3,008,741.70` → `R$ 2,048,995.60` (**Unexplained Gap: `R$ 0.00`**) |
| **Margin Integrity (SCD2)** | SCD2 Historical vs. SCD1 Latest Cost | `R$ 456,460.78` vs. `R$ 354,829.03` (**`R$ 101,631.75` distortion avoided**) |
| **Inventory Control Tower** | Latest-Day Risk & Capital Tied Up | `9` Curve A stockout SKUs (`R$ 117,019.62` 7d risk) · `34` phantom inventory events · `R$ 1,576,133.69` Curve C overstock |
| **Supply Chain (Sell-In)** | Supplier OTIF & Fill Rate | `R$ 12,619,830.06` received · `R$ 650,767.93` shortages · `65.00%` OTIF · `96.59%` Fill Rate · `6.8d` avg lead time (`3` suppliers <70% OTIF) |
| **Data Quality Gate** | Automated SQL Assertions | **`13 / 13 PASS`** |

---

## Core Engineering Highlights

- **Hybrid Public + Deterministic Retail Dataset:** Automatically ingests official **Olist Brazilian E-Commerce** CSVs if provided in `data/raw_olist/` (License: `CC BY-NC-SA 4.0`) and augments them with a deterministic (`seed=42`) physical retail generator simulating **45 stores**, **3 distribution centers**, **12 industrial suppliers**, **sell-in purchase order deliveries**, **historical CMV cost revisions (SCD2)**, and **daily store/SKU inventory snapshots**.
- **Dual Transformation Layer (`Dataform` + `dbt Core`):**
  - Native GCP **Dataform (`.sqlx`)** models with incremental `MERGE`, BigQuery `partitionBy`/`clusterBy`, and inline assertions ([`transform/dataform/`](transform/dataform/)).
  - Portable **dbt Core** mirror (`3 Facts + 5 Dims` + `schema.yml`) for multicloud portability ([`transform/dbt/`](transform/dbt/)).
- **Direct Handoff to BI & Lakehouse (`P0.2`):** `python -m src.cli export-gold` exports all 8 Gold tables into `data/gold/*.csv` (plus `.parquet` when `pyarrow` is installed) alongside `manifest.json`, ready for direct ingestion into Microsoft Fabric Lakehouse / Power BI.
- **BigQuery Sandbox FinOps Plan:** `python -m src.cli bq-plan` prints the unpartitioned baseline vs. partitioned/clustered Gold DDL and 3 dry-run benchmark queries ([`bigquery_benchmark.py`](src/warehouse/bigquery_benchmark.py)).
- **Architecture Decision Records (ADRs):**
  - [ADR-0001: Partitioning and Clustering Strategy in BigQuery Gold Marts](docs/adr/0001-partitioning-and-clustering-bigquery.md)
  - [ADR-0002: SCD Type 2 for Historical Product Cost (CMV) and Margin Accuracy](docs/adr/0002-scd-type2-historical-cmv-margin.md)
  - [ADR-0003: Dual Transformation Layer — Native GCP Dataform + dbt Core Mirror](docs/adr/0003-dual-transformation-dataform-and-dbt.md)

---

## Quickstart (Local Execution in < 30 Seconds)

```bash
# 1. Run full pipeline: generate Bronze -> build Silver/Gold DW -> export data/gold/ -> audit KPIs & 13 DQ checks
python -m src.cli run-all

# 2. Export only Gold tables for Power BI / Microsoft Fabric (data/gold/*.csv + manifest.json)
python -m src.cli export-gold

# 3. Inspect BigQuery Sandbox FinOps DDL & dry-run benchmark queries (offline)
python -m src.cli bq-plan

# 4. Run automated test suite & linter
pytest tests -q
ruff check src tests
```

---

## Repository Structure

```text
retail-modern-data-platform/
├── .github/workflows/ci.yml          # Automated CI: ruff + pytest + end-to-end pipeline build
├── docs/
│   ├── adr/                          # Architecture Decision Records (0001–0003)
│   ├── assets/lineage_dag.svg        # End-to-end Medallion lineage diagram
│   ├── architecture.md               # Formal architecture, grain contracts & LGPD governance
│   └── finops_cost_analysis.md       # BigQuery scan reduction & FinOps cost modeling
├── src/
│   ├── cli.py                        # CLI (generate | build | export-gold | audit | run-all | bq-plan)
│   ├── ingestion/
│   │   ├── schemas.py                # Strict Pydantic v2 contracts (extra="forbid")
│   │   └── retail_generator.py       # Deterministic Olist-compatible omnichannel generator
│   └── warehouse/
│       ├── bigquery_benchmark.py     # BigQuery Sandbox DDL & dry-run FinOps benchmark runner
│       └── local_runner.py           # Local Medallion SQL engine, Gold exporter & 13 DQ checks
├── transform/
│   ├── dataform/                     # GCP Dataform SQLX models (staging, intermediate, marts)
│   └── dbt/                          # Portable dbt Core mirror + schema.yml tests
├── tests/
│   └── test_retail_platform.py       # Unit, SCD2 accuracy, P&L, OTIF, export & DQ tests
├── .env.example
├── Makefile
└── pyproject.toml
```

---

## Data Source & License Attribution

- Public baseline schema compatibility: **Brazilian E-Commerce Public Dataset by Olist** ([Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)), licensed under **CC BY-NC-SA 4.0**. No private corporate or client data is used in this repository.
