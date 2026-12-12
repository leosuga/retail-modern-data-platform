# ADR-0003: Dual Transformation Layer — Native GCP Dataform + dbt Core Mirror

- **Status:** Accepted
- **Date:** 2026-11-17
- **Context:** In the modern Analytics Engineering ecosystem, organizations on Google Cloud frequently adopt **Dataform** (zero-infrastructure native orchestration inside BigQuery Console, JavaScript/SQLX syntax), while cross-cloud companies and international engineering teams overwhelmingly standardize on **dbt Core** (Jinja/SQL, multicloud portability across BigQuery, Snowflake, and Databricks).

## Decision

Maintain the **Dataform SQLX** pipeline as the primary GCP-native transformation specification (`transform/dataform/`) alongside a clean **dbt Core mirror** (`transform/dbt/`) covering the core Silver/Gold dimensional models (`dim_product_scd2`, `fct_sales_omnicanal`, and `schema.yml` data tests), while ensuring local execution and CI verification via a zero-dependency SQL runner (`src/warehouse/local_runner.py`).

## Alternatives Considered

- **Dataform Only:** Ideal for pure-GCP teams, but misses portability patterns and Jinja-based incremental/macro conventions expected by multicloud dbt teams.
- **dbt Only:** Requires external orchestration (Airflow, Cloud Run, or dbt Cloud licensing) when deploying on GCP-only clients that prefer native BigQuery scheduling.

## Consequences

- **Positive:** Demonstrates mastery of both leading SQL transformation paradigms without duplicating business logic in Python — both layers share identical dimensional contracts, grain definitions, and assertion semantics.
- **Negative / Trade-off:** Any schema evolution in Gold marts must update both SQLX and dbt SQL models (kept disciplined via shared grain contracts and CI checks).
