"""Automated unit, contract, SCD2 margin, P&L reconciliation, sell-in OTIF, and DQ tests."""

from __future__ import annotations

import json
import sqlite3
import xml.etree.ElementTree as ET
from datetime import date
from pathlib import Path

import pytest
from pydantic import ValidationError

from src.ingestion.retail_generator import generate_bronze_dataset
from src.ingestion.schemas import (
    OrderItemRecord,
    ProductCostHistoryRecord,
    SupplierDeliveryRecord,
)
from src.warehouse.bigquery_benchmark import generate_bigquery_ddl_and_benchmarks
from src.warehouse.local_runner import (
    audit_local_warehouse,
    build_local_warehouse,
    export_gold_marts,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_pydantic_contracts_reject_invalid_cost_otif_and_extra_fields() -> None:
    with pytest.raises(ValidationError):
        ProductCostHistoryRecord(
            product_version_sk="SKU-0001-V1",
            product_id="SKU-0001",
            sku_code="EAN789001",
            product_name="Test SKU",
            category="Eletrônicos",
            abc_class="A",
            list_price_brl=100.0,
            unit_cost_brl=120.0,  # Invalid: cost >= list price
            effective_from=date(2026, 1, 1),
            effective_to=None,
            is_current=True,
        )

    with pytest.raises(ValidationError):
        OrderItemRecord(
            order_id="ORD-000001",
            order_item_seq=1,
            product_id="SKU-0001",
            quantity=1,
            gross_unit_price_brl=100.0,
            discount_brl=10.0,
            tax_rate=0.18,
            unexpected_column="should_fail",  # type: ignore[call-arg]
        )

    with pytest.raises(ValidationError):
        SupplierDeliveryRecord(
            delivery_id="DEL-00001",
            purchase_order_id="PO-00001",
            supplier_id="SUP-001",
            destination_store_id="DC-01",
            product_id="SKU-0001",
            po_date=date(2026, 5, 1),
            expected_delivery_date=date(2026, 5, 6),
            delivery_date=date(2026, 5, 9),  # Late
            ordered_qty=100,
            received_qty=100,
            unit_cost_brl=50.0,
            on_time_flag=True,  # Mismatch: delivered after expected date
            in_full_flag=True,
            otif_flag=True,
        )


def test_generator_is_deterministic_across_runs(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    sum_a = generate_bronze_dataset(dir_a, seed=42, num_physical_stores=10, num_days=30)
    sum_b = generate_bronze_dataset(dir_b, seed=42, num_physical_stores=10, num_days=30)

    assert sum_a.orders_count == sum_b.orders_count
    assert sum_a.order_items_count == sum_b.order_items_count
    assert sum_a.suppliers_count == 12
    assert sum_a.deliveries_count == sum_b.deliveries_count

    for fname in (
        "stores.csv",
        "suppliers.csv",
        "product_cost_history.csv",
        "order_headers.csv",
        "order_items.csv",
        "supplier_deliveries.csv",
        "inventory_daily_snapshots.csv",
    ):
        assert (dir_a / fname).read_text(encoding="utf-8") == (dir_b / fname).read_text(
            encoding="utf-8"
        )


def test_end_to_end_warehouse_star_schema_scd2_reconciliation_and_sell_in(tmp_path: Path) -> None:
    bronze_dir = tmp_path / "bronze"
    db_path = tmp_path / "warehouse" / "retail_dw.db"

    generate_bronze_dataset(bronze_dir, seed=42, num_physical_stores=20, num_days=180)
    build_local_warehouse(bronze_dir, db_path)
    report = audit_local_warehouse(db_path)

    # All 13 automated Data Quality assertions must pass
    assert report.all_assertions_passed, [a for a in report.assertions if not a.passed]
    assert report.sales_rows > 3000
    assert report.inventory_rows > 5000
    assert report.sell_in_rows == 540
    assert report.suppliers_count == 12
    assert report.customers_rfm_count > 500
    assert report.retail_dates_count >= 180

    # Commercial vs Financial P&L reconciliation balances to zero
    assert report.gross_captured_revenue_brl > report.net_invoiced_revenue_brl
    assert report.canceled_returned_gross_brl > 0
    assert report.reconciliation_diff_brl == 0.0

    # SCD Type 2 preserves higher historical margin compared to naive SCD1 latest-cost overwrite
    assert report.scd2_historical_cogs_brl < report.scd1_naive_cogs_brl
    assert report.scd2_vs_scd1_margin_distortion_brl > 0

    # Inventory control tower detects retail pathologies
    assert report.curve_a_stockout_skus > 0
    assert report.estimated_7d_lost_revenue_brl > 0
    assert report.phantom_inventory_events > 0
    assert report.overstock_capital_brl > 0

    # Supply Chain & Sell-In OTIF metrics
    assert report.sell_in_total_received_brl > 0
    assert report.sell_in_shortage_amount_brl > 0
    assert 0.0 < report.sell_in_otif_rate_pct < 100.0
    assert 70.0 < report.sell_in_avg_fill_rate_pct < 100.0
    assert report.sell_in_avg_lead_time_days > 0
    assert report.critical_suppliers_below_70_otif >= 1

    # Verify RFM segments and commercial calendar flags exist in SQLite
    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT DISTINCT rfm_segment FROM gold_dim_customer_rfm").fetchall()
        segments = {r[0] for r in rows}
        assert len(segments) >= 3
        promo_days = conn.execute(
            "SELECT COUNT(*) FROM gold_dim_date_retail WHERE is_promotional_week = 1"
        ).fetchone()[0]
        assert promo_days > 0


def test_dataform_and_dbt_transformation_artifacts_exist() -> None:
    df_dir = PROJECT_ROOT / "transform" / "dataform"
    dbt_dir = PROJECT_ROOT / "transform" / "dbt"

    expected_paths = [
        df_dir / "workflow_settings.yaml",
        df_dir / "definitions" / "staging" / "stg_orders.sqlx",
        df_dir / "definitions" / "intermediate" / "int_dim_product_scd2.sqlx",
        df_dir / "definitions" / "marts" / "dim_store.sqlx",
        df_dir / "definitions" / "marts" / "dim_supplier.sqlx",
        df_dir / "definitions" / "marts" / "dim_customer_rfm.sqlx",
        df_dir / "definitions" / "marts" / "dim_date_retail.sqlx",
        df_dir / "definitions" / "marts" / "fct_sales_omnicanal.sqlx",
        df_dir / "definitions" / "marts" / "fct_inventory_daily.sqlx",
        df_dir / "definitions" / "marts" / "fct_sell_in_purchases.sqlx",
        dbt_dir / "dbt_project.yml",
        dbt_dir / "models" / "schema.yml",
        dbt_dir / "models" / "marts" / "dim_store.sql",
        dbt_dir / "models" / "marts" / "dim_supplier.sql",
        dbt_dir / "models" / "marts" / "dim_product_scd2.sql",
        dbt_dir / "models" / "marts" / "dim_customer_rfm.sql",
        dbt_dir / "models" / "marts" / "dim_date_retail.sql",
        dbt_dir / "models" / "marts" / "fct_sales_omnicanal.sql",
        dbt_dir / "models" / "marts" / "fct_inventory_daily.sql",
        dbt_dir / "models" / "marts" / "fct_sell_in_purchases.sql",
    ]
    for path in expected_paths:
        assert path.exists(), f"Missing transformation artifact: {path}"


def test_export_gold_marts_writes_all_eight_tables_and_manifest(tmp_path: Path) -> None:
    bronze_dir = tmp_path / "bronze"
    gold_dir = tmp_path / "gold"
    db_path = tmp_path / "warehouse" / "retail_dw.db"

    generate_bronze_dataset(bronze_dir, seed=42, num_physical_stores=12, num_days=60)
    build_local_warehouse(bronze_dir, db_path)
    report = audit_local_warehouse(db_path)
    summary = export_gold_marts(db_path, gold_dir)

    assert len(summary.artifacts) == 8
    assert summary.manifest_path.exists()

    manifest = json.loads(summary.manifest_path.read_text(encoding="utf-8"))
    by_name = {entry["name"]: entry for entry in manifest["tables"]}
    assert set(by_name.keys()) == {
        "dim_store",
        "dim_supplier",
        "dim_product_scd2",
        "dim_customer_rfm",
        "dim_date_retail",
        "fct_sales_omnicanal",
        "fct_inventory_daily",
        "fct_sell_in_purchases",
    }
    assert by_name["fct_sales_omnicanal"]["rows"] == report.sales_rows
    assert by_name["fct_inventory_daily"]["rows"] == report.inventory_rows
    assert by_name["fct_sell_in_purchases"]["rows"] == report.sell_in_rows
    for entry in manifest["tables"]:
        assert (gold_dir / entry["csv_file"]).exists()


def test_bigquery_finops_plan_and_architecture_docs_exist() -> None:
    plan = generate_bigquery_ddl_and_benchmarks(project_id="demo-retail-gcp")
    assert "PARTITION BY order_date" in plan.ddl_partitioned_clustered_gold
    assert "CLUSTER BY store_id, product_id" in plan.ddl_partitioned_clustered_gold
    assert "require_partition_filter = TRUE" in plan.ddl_partitioned_clustered_gold
    assert len(plan.benchmark_queries) == 3

    arch_doc = PROJECT_ROOT / "docs" / "architecture.md"
    dag_svg = PROJECT_ROOT / "docs" / "assets" / "lineage_dag.svg"
    assert arch_doc.exists()
    assert dag_svg.exists()
    ET.fromstring(dag_svg.read_text(encoding="utf-8"))

    readme_en = (PROJECT_ROOT / "README.md").read_text(encoding="utf-8")
    readme_pt = (PROJECT_ROOT / "README.pt-br.md").read_text(encoding="utf-8")
    assert "docs/assets/lineage_dag.svg" in readme_en
    assert "docs/assets/lineage_dag.svg" in readme_pt
    assert "docs/architecture.md" in readme_en
    assert "docs/architecture.md" in readme_pt
