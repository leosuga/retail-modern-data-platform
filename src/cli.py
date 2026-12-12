"""CLI entrypoint for retail-modern-data-platform."""

from __future__ import annotations

import argparse
from pathlib import Path

from src.ingestion.retail_generator import generate_bronze_dataset
from src.warehouse.bigquery_benchmark import generate_bigquery_ddl_and_benchmarks
from src.warehouse.local_runner import (
    audit_local_warehouse,
    build_local_warehouse,
    export_gold_marts,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RAW_OLIST = PROJECT_ROOT / "data" / "raw_olist"
DEFAULT_BRONZE = PROJECT_ROOT / "data" / "bronze"
DEFAULT_GOLD = PROJECT_ROOT / "data" / "gold"
DEFAULT_DB = PROJECT_ROOT / "data" / "warehouse" / "retail_dw.db"


def _print_audit(bronze_dir: Path, db_path: Path) -> int:
    report = audit_local_warehouse(db_path)
    print("\n=== Retail Modern Data Platform — Executive & Data Quality Audit ===")
    print(f"Warehouse DB: {report.db_path}")
    print(
        f"Gold Star Schema: 3 Facts (Sales {report.sales_rows:,} | "
        f"Inventory {report.inventory_rows:,} | Sell-In {report.sell_in_rows:,}) · "
        f"5 Dims (Suppliers {report.suppliers_count} | "
        f"Customers RFM {report.customers_rfm_count:,} | "
        f"Dates {report.retail_dates_count})"
    )
    print("\n[1] Commercial vs. Financial P&L Reconciliation (BRL):")
    print(
        f"  (+) Gross Captured Revenue (POS + E-Comm): "
        f"R$ {report.gross_captured_revenue_brl:,.2f}"
    )
    print(
        f"  (-) Cancellations & Returns:               "
        f"R$ {report.canceled_returned_gross_brl:,.2f}"
    )
    print(f"  (-) Recognized Promotional Discounts:      R$ {report.recognized_discount_brl:,.2f}")
    print(f"  (-) State Taxes (ICMS/PIS/COFINS proxy):   R$ {report.tax_brl:,.2f}")
    print(f"  (=) Net Invoiced Revenue (Finance):        R$ {report.net_invoiced_revenue_brl:,.2f}")
    print(f"  [Reconciliation Unexplained Gap]:          R$ {report.reconciliation_diff_brl:,.2f}")

    print("\n[2] SCD Type 2 vs. SCD Type 1 Margin Integrity Proof (BRL):")
    print(f"  True Historical COGS (SCD2):               R$ {report.scd2_historical_cogs_brl:,.2f}")
    print(
        f"  True Historical Gross Margin (SCD2):       "
        f"R$ {report.scd2_historical_margin_brl:,.2f}"
    )
    print(f"  Naive Overwrite COGS (SCD1 Latest Cost):   R$ {report.scd1_naive_cogs_brl:,.2f}")
    print(f"  Naive Margin (SCD1 Distorted):             R$ {report.scd1_naive_margin_brl:,.2f}")
    print(
        f"  Historical Margin Distortion Avoided:      "
        f"R$ {report.scd2_vs_scd1_margin_distortion_brl:,.2f}"
    )

    print("\n[3] Latest-Day Inventory Control Tower:")
    print(f"  Curve A Stockout SKUs:                     {report.curve_a_stockout_skus}")
    print(
        f"  Estimated 7-Day Lost Revenue (Curve A):    "
        f"R$ {report.estimated_7d_lost_revenue_brl:,.2f}"
    )
    print(f"  Phantom Inventory Events (Store x SKU):    {report.phantom_inventory_events}")
    print(f"  Overstock Capital Tied Up (Curve C):       R$ {report.overstock_capital_brl:,.2f}")

    print("\n[4] Supply Chain & Sell-In Performance (Suppliers & OTIF):")
    print(
        f"  Total Received Sell-In Cost (BRL):         "
        f"R$ {report.sell_in_total_received_brl:,.2f}"
    )
    print(
        f"  Order Cuts / Shortage Value (BRL):         "
        f"R$ {report.sell_in_shortage_amount_brl:,.2f}"
    )
    print(f"  OTIF Rate (On-Time In-Full):               {report.sell_in_otif_rate_pct:.2f}%")
    print(f"  Average Fill Rate:                         {report.sell_in_avg_fill_rate_pct:.2f}%")
    print(
        f"  Average Lead Time:                         "
        f"{report.sell_in_avg_lead_time_days:.1f} days"
    )
    print(
        f"  Critical Suppliers (OTIF < 70%):           "
        f"{report.critical_suppliers_below_70_otif}"
    )

    print("\n[5] Automated Data Quality Assertions:")
    for item in report.assertions:
        status = "PASS" if item.passed else f"FAIL ({item.violations})"
        print(f"  [{status}] {item.name} — {item.detail}")

    return 0 if report.all_assertions_passed else 1


def _print_bq_plan(project_id: str) -> int:
    plan = generate_bigquery_ddl_and_benchmarks(project_id=project_id)
    print("\n=== BigQuery Sandbox — DDL & FinOps Dry-Run Benchmark Plan ===")
    print(f"Project: {plan.project_id} | Bronze: {plan.dataset_bronze} | Gold: {plan.dataset_gold}")
    print("\n-- [1] Baseline Unpartitioned Table DDL:")
    print(plan.ddl_unpartitioned_baseline)
    print("\n-- [2] FinOps-Optimized Partitioned & Clustered Gold DDL:")
    print(plan.ddl_partitioned_clustered_gold)
    print("\n-- [3] Benchmark Queries (Run with QueryJobConfig(dry_run=True)):")
    for qname, (base_sql, opt_sql) in plan.benchmark_queries.items():
        print(f"\n### {qname} (Baseline vs Optimized):")
        print("-- Baseline:")
        print(base_sql)
        print("-- Optimized:")
        print(opt_sql)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Retail Modern Data Platform CLI")
    parser.add_argument(
        "command",
        choices=["generate", "build", "export-gold", "audit", "run-all", "bq-plan"],
        help="Pipeline stage to execute.",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--stores", type=int, default=45)
    parser.add_argument("--days", type=int, default=180)
    parser.add_argument("--project-id", type=str, default="your-gcp-project-id")
    args = parser.parse_args(argv)

    if args.command == "bq-plan":
        return _print_bq_plan(args.project_id)

    if args.command in ("generate", "run-all"):
        summary = generate_bronze_dataset(
            bronze_dir=DEFAULT_BRONZE,
            raw_olist_dir=DEFAULT_RAW_OLIST,
            seed=args.seed,
            num_physical_stores=args.stores,
            num_days=args.days,
        )
        print(
            f"Generated Bronze ({summary.source_mode}): "
            f"{summary.stores_count} stores, "
            f"{summary.suppliers_count} suppliers, "
            f"{summary.product_versions_count} SCD2 product versions, "
            f"{summary.orders_count} orders, "
            f"{summary.order_items_count} items, "
            f"{summary.deliveries_count} sell-in deliveries, "
            f"{summary.inventory_snapshots_count} inventory snapshots."
        )

    if args.command in ("build", "run-all"):
        build_local_warehouse(DEFAULT_BRONZE, DEFAULT_DB)
        print(f"Built local Medallion warehouse at {DEFAULT_DB}")

    if args.command in ("export-gold", "run-all"):
        export_summary = export_gold_marts(DEFAULT_DB, DEFAULT_GOLD)
        total_rows = sum(a.rows for a in export_summary.artifacts)
        fmt = "csv+parquet" if export_summary.parquet_enabled else "csv"
        print(
            f"Exported {len(export_summary.artifacts)} Gold tables ({total_rows:,} rows, {fmt}) "
            f"to {export_summary.gold_dir} (manifest: {export_summary.manifest_path.name})"
        )

    if args.command in ("audit", "run-all"):
        return _print_audit(DEFAULT_BRONZE, DEFAULT_DB)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
