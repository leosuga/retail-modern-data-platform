"""BigQuery Sandbox DDL and FinOps benchmark query generator + optional dry-run runner."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class BigQueryBenchmarkPlan:
    project_id: str
    dataset_bronze: str
    dataset_gold: str
    ddl_unpartitioned_baseline: str
    ddl_partitioned_clustered_gold: str
    benchmark_queries: dict[str, tuple[str, str]]


@dataclass(frozen=True)
class DryRunMeasurement:
    query_name: str
    baseline_bytes: int
    optimized_bytes: int
    reduction_pct: float


def generate_bigquery_ddl_and_benchmarks(
    project_id: str = "your-gcp-project-id",
    dataset_bronze: str = "retail_bronze",
    dataset_gold: str = "retail_gold",
) -> BigQueryBenchmarkPlan:
    """Generate BigQuery Sandbox DDL and 3 FinOps comparison queries (baseline vs Gold)."""
    ddl_baseline = f"""
CREATE OR REPLACE TABLE `{project_id}.{dataset_bronze}.sales_unpartitioned_baseline` AS
SELECT *
FROM `{project_id}.{dataset_gold}.fct_sales_omnicanal`;
""".strip()

    ddl_optimized = f"""
CREATE OR REPLACE TABLE `{project_id}.{dataset_gold}.fct_sales_omnicanal_opt`
PARTITION BY order_date
CLUSTER BY store_id, product_id
OPTIONS (
  require_partition_filter = TRUE,
  description = "FinOps-optimized Gold sales fact partitioned by day and clustered by store/SKU"
) AS
SELECT *
FROM `{project_id}.{dataset_gold}.fct_sales_omnicanal`;
""".strip()

    queries: dict[str, tuple[str, str]] = {
        "q1_last_30d_regional_margin": (
            f"""
            SELECT
              store_id,
              ROUND(SUM(net_invoiced_revenue_brl), 2) AS net_revenue_brl,
              ROUND(SUM(historical_gross_margin_brl), 2) AS gross_margin_brl
            FROM `{project_id}.{dataset_bronze}.sales_unpartitioned_baseline`
            WHERE order_date BETWEEN DATE('2026-10-01') AND DATE('2026-10-31')
              AND store_id IN ('STR-001', 'STR-002', 'ECOM-01')
            GROUP BY store_id;
            """.strip(),
            f"""
            SELECT
              store_id,
              ROUND(SUM(net_invoiced_revenue_brl), 2) AS net_revenue_brl,
              ROUND(SUM(historical_gross_margin_brl), 2) AS gross_margin_brl
            FROM `{project_id}.{dataset_gold}.fct_sales_omnicanal_opt`
            WHERE order_date BETWEEN DATE('2026-10-01') AND DATE('2026-10-31')
              AND store_id IN ('STR-001', 'STR-002', 'ECOM-01')
            GROUP BY store_id;
            """.strip(),
        ),
        "q2_curve_a_sku_pnl_drilldown": (
            f"""
            SELECT
              product_id,
              SUM(quantity) AS units_sold,
              ROUND(SUM(historical_gross_margin_brl), 2) AS margin_brl
            FROM `{project_id}.{dataset_bronze}.sales_unpartitioned_baseline`
            WHERE order_date >= DATE('2026-10-15')
              AND abc_class = 'A'
            GROUP BY product_id
            ORDER BY margin_brl DESC;
            """.strip(),
            f"""
            SELECT
              product_id,
              SUM(quantity) AS units_sold,
              ROUND(SUM(historical_gross_margin_brl), 2) AS margin_brl
            FROM `{project_id}.{dataset_gold}.fct_sales_omnicanal_opt`
            WHERE order_date >= DATE('2026-10-15')
              AND abc_class = 'A'
            GROUP BY product_id
            ORDER BY margin_brl DESC;
            """.strip(),
        ),
        "q3_channel_pnl_reconciliation_window": (
            f"""
            SELECT
              channel,
              ROUND(SUM(gross_captured_revenue_brl), 2) AS captured_brl,
              ROUND(SUM(canceled_returned_gross_brl), 2) AS canceled_returned_brl,
              ROUND(SUM(net_invoiced_revenue_brl), 2) AS net_invoiced_brl
            FROM `{project_id}.{dataset_bronze}.sales_unpartitioned_baseline`
            WHERE order_date BETWEEN DATE('2026-09-01') AND DATE('2026-09-30')
            GROUP BY channel;
            """.strip(),
            f"""
            SELECT
              channel,
              ROUND(SUM(gross_captured_revenue_brl), 2) AS captured_brl,
              ROUND(SUM(canceled_returned_gross_brl), 2) AS canceled_returned_brl,
              ROUND(SUM(net_invoiced_revenue_brl), 2) AS net_invoiced_brl
            FROM `{project_id}.{dataset_gold}.fct_sales_omnicanal_opt`
            WHERE order_date BETWEEN DATE('2026-09-01') AND DATE('2026-09-30')
            GROUP BY channel;
            """.strip(),
        ),
    }

    return BigQueryBenchmarkPlan(
        project_id=project_id,
        dataset_bronze=dataset_bronze,
        dataset_gold=dataset_gold,
        ddl_unpartitioned_baseline=ddl_baseline,
        ddl_partitioned_clustered_gold=ddl_optimized,
        benchmark_queries=queries,
    )


def run_bigquery_dry_run_benchmark(
    project_id: str | None = None,
    dataset_bronze: str = "retail_bronze",
    dataset_gold: str = "retail_gold",
) -> list[DryRunMeasurement]:
    """Execute BigQuery dry-run byte-scan benchmark when cloud extras and credentials exist."""
    resolved_project = project_id or os.getenv("GCP_PROJECT_ID")
    if not resolved_project or resolved_project == "your-gcp-project-id":
        raise RuntimeError(
            "GCP_PROJECT_ID is not configured. Set GCP_PROJECT_ID and ADC credentials "
            "or run `python -m src.cli bq-plan` to inspect the offline DDL & query plan."
        )

    try:
        from google.cloud import bigquery  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "google-cloud-bigquery is not installed. Install optional dependencies with "
            '`pip install -e ".[cloud]"` to execute live BigQuery dry-runs.'
        ) from exc

    plan = generate_bigquery_ddl_and_benchmarks(
        project_id=resolved_project,
        dataset_bronze=dataset_bronze,
        dataset_gold=dataset_gold,
    )
    client = bigquery.Client(project=resolved_project)
    job_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)

    measurements: list[DryRunMeasurement] = []
    for name, (baseline_sql, optimized_sql) in plan.benchmark_queries.items():
        base_bytes = int(client.query(baseline_sql, job_config=job_config).total_bytes_processed)
        opt_bytes = int(client.query(optimized_sql, job_config=job_config).total_bytes_processed)
        reduction = ((base_bytes - opt_bytes) / base_bytes * 100.0) if base_bytes > 0 else 0.0
        measurements.append(
            DryRunMeasurement(
                query_name=name,
                baseline_bytes=base_bytes,
                optimized_bytes=opt_bytes,
                reduction_pct=round(reduction, 2),
            )
        )
    return measurements
