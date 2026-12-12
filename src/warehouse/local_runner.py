"""Zero-dependency local SQL warehouse engine implementing Medallion + SCD2 + DQ assertions."""

from __future__ import annotations

import csv
import json
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path


@dataclass(frozen=True)
class AssertionResult:
    name: str
    passed: bool
    violations: int
    detail: str


@dataclass(frozen=True)
class WarehouseAuditReport:
    db_path: Path
    sales_rows: int
    inventory_rows: int
    sell_in_rows: int
    suppliers_count: int
    customers_rfm_count: int
    retail_dates_count: int
    gross_captured_revenue_brl: float
    canceled_returned_gross_brl: float
    recognized_discount_brl: float
    tax_brl: float
    net_invoiced_revenue_brl: float
    reconciliation_diff_brl: float
    scd2_historical_cogs_brl: float
    scd2_historical_margin_brl: float
    scd1_naive_cogs_brl: float
    scd1_naive_margin_brl: float
    scd2_vs_scd1_margin_distortion_brl: float
    curve_a_stockout_skus: int
    estimated_7d_lost_revenue_brl: float
    phantom_inventory_events: int
    overstock_capital_brl: float
    sell_in_total_received_brl: float
    sell_in_shortage_amount_brl: float
    sell_in_otif_rate_pct: float
    sell_in_avg_fill_rate_pct: float
    sell_in_avg_lead_time_days: float
    critical_suppliers_below_70_otif: int
    assertions: list[AssertionResult]

    @property
    def all_assertions_passed(self) -> bool:
        return all(a.passed for a in self.assertions)


@dataclass(frozen=True)
class GoldExportArtifact:
    name: str
    role: str
    primary_key: list[str]
    rows: int
    csv_file: str
    parquet_file: str | None


@dataclass(frozen=True)
class GoldExportSummary:
    gold_dir: Path
    manifest_path: Path
    artifacts: list[GoldExportArtifact]
    parquet_enabled: bool


def _load_csv_into_table(
    conn: sqlite3.Connection,
    csv_path: Path,
    table_name: str,
    int_cols: set[str] | None = None,
    real_cols: set[str] | None = None,
) -> int:
    int_cols = int_cols or set()
    real_cols = real_cols or set()

    with csv_path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        cols = list(reader.fieldnames or [])
        if not cols:
            raise ValueError(f"Empty CSV header in {csv_path}")

        col_defs: list[str] = []
        for col in cols:
            if col in int_cols:
                col_defs.append(f"{col} INTEGER")
            elif col in real_cols:
                col_defs.append(f"{col} REAL")
            else:
                col_defs.append(f"{col} TEXT")

        conn.execute(f"DROP TABLE IF EXISTS {table_name}")
        conn.execute(f"CREATE TABLE {table_name} ({', '.join(col_defs)})")

        placeholders = ", ".join("?" for _ in cols)
        insert_sql = f"INSERT INTO {table_name} ({', '.join(cols)}) VALUES ({placeholders})"

        batch: list[tuple[object, ...]] = []
        for row in reader:
            parsed: list[object] = []
            for col in cols:
                val = row[col]
                if col in int_cols:
                    parsed.append(int(val))
                elif col in real_cols:
                    parsed.append(float(val))
                elif val == "":
                    parsed.append(None)
                else:
                    parsed.append(val)
            batch.append(tuple(parsed))

        conn.executemany(insert_sql, batch)
        return len(batch)


def build_local_warehouse(bronze_dir: Path, db_path: Path) -> None:
    """Ingest Bronze CSVs into SQLite and build complete Gold Star Schema (3 Facts + 5 Dims)."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()

    with sqlite3.connect(db_path) as conn:
        _load_csv_into_table(conn, bronze_dir / "stores.csv", "bronze_stores")
        _load_csv_into_table(
            conn,
            bronze_dir / "suppliers.csv",
            "bronze_suppliers",
            int_cols={"contract_lead_time_days", "payment_terms_days"},
        )
        _load_csv_into_table(
            conn,
            bronze_dir / "product_cost_history.csv",
            "bronze_product_cost_history",
            real_cols={"list_price_brl", "unit_cost_brl"},
        )
        _load_csv_into_table(
            conn,
            bronze_dir / "order_headers.csv",
            "bronze_order_headers",
            real_cols={"freight_brl"},
        )
        _load_csv_into_table(
            conn,
            bronze_dir / "order_items.csv",
            "bronze_order_items",
            int_cols={"order_item_seq", "quantity"},
            real_cols={"gross_unit_price_brl", "discount_brl", "tax_rate"},
        )
        _load_csv_into_table(
            conn,
            bronze_dir / "supplier_deliveries.csv",
            "bronze_supplier_deliveries",
            int_cols={"ordered_qty", "received_qty"},
            real_cols={"unit_cost_brl"},
        )
        _load_csv_into_table(
            conn,
            bronze_dir / "inventory_daily_snapshots.csv",
            "bronze_inventory_daily_snapshots",
            int_cols={"system_stock_qty", "days_since_last_sale"},
            real_cols={"avg_daily_sales_qty"},
        )

        # Silver + Gold Star Schema (5 Conformed Dimensions + 3 Facts)
        conn.executescript(
            """
            CREATE TABLE silver_orders AS
            SELECT
                h.order_id,
                i.order_item_seq,
                h.customer_id,
                h.store_id,
                h.channel,
                h.order_status,
                h.order_date,
                h.order_timestamp,
                i.product_id,
                i.quantity,
                i.gross_unit_price_brl,
                i.discount_brl,
                i.tax_rate,
                h.freight_brl AS order_freight_brl,
                CASE
                    WHEN h.order_status IN ('delivered', 'invoiced') THEN 1
                    ELSE 0
                END AS is_financially_recognized
            FROM bronze_order_headers AS h
            INNER JOIN bronze_order_items AS i
                ON h.order_id = i.order_id;

            -- Dim 1: Stores, E-Commerce & Distribution Centers
            CREATE TABLE gold_dim_store AS
            SELECT
                store_id,
                store_code,
                store_name,
                channel,
                region,
                state,
                city,
                opened_date,
                CASE WHEN same_store_eligible = 'True' THEN 1 ELSE 0 END AS same_store_eligible
            FROM bronze_stores;

            -- Dim 2: Industrial Suppliers
            CREATE TABLE gold_dim_supplier AS
            SELECT
                supplier_id,
                supplier_name,
                category_specialty,
                contract_lead_time_days,
                payment_terms_days,
                state
            FROM bronze_suppliers;

            -- Dim 3: Product Master SCD Type 2 (Historical CMV & List Price)
            CREATE TABLE gold_dim_product_scd2 AS
            SELECT
                product_version_sk,
                product_id,
                sku_code,
                product_name,
                category,
                abc_class,
                list_price_brl,
                unit_cost_brl,
                effective_from,
                effective_to,
                CASE WHEN is_current = 'True' THEN 1 ELSE 0 END AS is_current
            FROM bronze_product_cost_history;

            -- Dim 4: Commercial Retail Calendar (4-5-4 NRF proxy + Promotional Windows)
            CREATE TABLE gold_dim_date_retail AS
            WITH RECURSIVE bounds AS (
                SELECT
                    MIN(dt) AS min_date,
                    MAX(dt) AS max_date
                FROM (
                    SELECT order_date AS dt FROM bronze_order_headers
                    UNION ALL
                    SELECT po_date AS dt FROM bronze_supplier_deliveries
                    UNION ALL
                    SELECT delivery_date AS dt FROM bronze_supplier_deliveries
                    UNION ALL
                    SELECT snapshot_date AS dt FROM bronze_inventory_daily_snapshots
                )
            ),
            dates(date_key) AS (
                SELECT min_date FROM bounds
                UNION ALL
                SELECT DATE(date_key, '+1 day')
                FROM dates, bounds
                WHERE date_key < bounds.max_date
            )
            SELECT
                date_key,
                CAST(strftime('%Y', date_key) AS INTEGER) AS year,
                CAST(strftime('%m', date_key) AS INTEGER) AS month,
                CAST(strftime('%d', date_key) AS INTEGER) AS day_of_month,
                'Q' || CAST(((CAST(strftime('%m', date_key) AS INTEGER) - 1) / 3) + 1 AS TEXT)
                    AS fiscal_quarter,
                CAST((CAST(strftime('%j', date_key) AS INTEGER) - 1) / 7 + 1 AS INTEGER)
                    AS nrf_454_week,
                CAST(strftime('%w', date_key) AS INTEGER) AS day_of_week,
                CASE CAST(strftime('%w', date_key) AS INTEGER)
                    WHEN 0 THEN 'Sunday'
                    WHEN 1 THEN 'Monday'
                    WHEN 2 THEN 'Tuesday'
                    WHEN 3 THEN 'Wednesday'
                    WHEN 4 THEN 'Thursday'
                    WHEN 5 THEN 'Friday'
                    ELSE 'Saturday'
                END AS day_name,
                CASE
                    WHEN strftime('%w', date_key) IN ('0', '6') THEN 1
                    ELSE 0
                END AS is_weekend,
                CASE
                    WHEN CAST(strftime('%d', date_key) AS INTEGER) <= 7
                      OR CAST(strftime('%m', date_key) AS INTEGER) = 11 THEN 1
                    ELSE 0
                END AS is_promotional_week
            FROM dates;

            -- Fact 1: Omnichannel Sales (Sell-out) with SCD2 CMV & P&L Reconciliation
            CREATE TABLE gold_fct_sales_omnicanal AS
            WITH current_costs AS (
                SELECT product_id, unit_cost_brl AS current_unit_cost_brl
                FROM gold_dim_product_scd2
                WHERE is_current = 1
            ),
            base AS (
                SELECT
                    o.order_id,
                    o.order_item_seq,
                    o.order_date,
                    o.customer_id,
                    o.store_id,
                    o.channel,
                    o.order_status,
                    o.is_financially_recognized,
                    o.product_id,
                    p.product_version_sk,
                    p.category,
                    p.abc_class,
                    o.quantity,
                    ROUND(o.quantity * o.gross_unit_price_brl, 2) AS gross_captured_revenue_brl,
                    ROUND(o.discount_brl, 2) AS raw_discount_brl,
                    o.tax_rate,
                    p.unit_cost_brl AS historical_unit_cost_brl,
                    cc.current_unit_cost_brl
                FROM silver_orders AS o
                INNER JOIN gold_dim_product_scd2 AS p
                    ON o.product_id = p.product_id
                    AND o.order_date >= p.effective_from
                    AND o.order_date <= COALESCE(p.effective_to, '9999-12-31')
                INNER JOIN current_costs AS cc
                    ON o.product_id = cc.product_id
            ),
            computed AS (
                SELECT
                    order_id,
                    order_item_seq,
                    order_date,
                    customer_id,
                    store_id,
                    channel,
                    order_status,
                    is_financially_recognized,
                    product_id,
                    product_version_sk,
                    category,
                    abc_class,
                    quantity,
                    gross_captured_revenue_brl,
                    CASE
                        WHEN is_financially_recognized = 0 THEN gross_captured_revenue_brl
                        ELSE 0.0
                    END AS canceled_returned_gross_brl,
                    CASE
                        WHEN is_financially_recognized = 1 THEN raw_discount_brl
                        ELSE 0.0
                    END AS recognized_discount_brl,
                    CASE
                        WHEN is_financially_recognized = 1
                            THEN ROUND(
                                (gross_captured_revenue_brl - raw_discount_brl) * tax_rate, 2
                            )
                        ELSE 0.0
                    END AS tax_brl,
                    CASE
                        WHEN is_financially_recognized = 1
                            THEN ROUND(quantity * historical_unit_cost_brl, 2)
                        ELSE 0.0
                    END AS historical_cogs_brl,
                    CASE
                        WHEN is_financially_recognized = 1
                            THEN ROUND(quantity * current_unit_cost_brl, 2)
                        ELSE 0.0
                    END AS naive_scd1_cogs_brl
                FROM base
            )
            SELECT
                order_id,
                order_item_seq,
                order_date,
                customer_id,
                store_id,
                channel,
                order_status,
                is_financially_recognized,
                product_id,
                product_version_sk,
                category,
                abc_class,
                quantity,
                gross_captured_revenue_brl,
                canceled_returned_gross_brl,
                recognized_discount_brl,
                tax_brl,
                ROUND(
                    gross_captured_revenue_brl
                    - canceled_returned_gross_brl
                    - recognized_discount_brl
                    - tax_brl,
                    2
                ) AS net_invoiced_revenue_brl,
                historical_cogs_brl,
                ROUND(
                    (
                        gross_captured_revenue_brl
                        - canceled_returned_gross_brl
                        - recognized_discount_brl
                        - tax_brl
                    ) - historical_cogs_brl,
                    2
                ) AS historical_gross_margin_brl,
                naive_scd1_cogs_brl,
                ROUND(
                    (
                        gross_captured_revenue_brl
                        - canceled_returned_gross_brl
                        - recognized_discount_brl
                        - tax_brl
                    ) - naive_scd1_cogs_brl,
                    2
                ) AS naive_scd1_margin_brl
            FROM computed;

            -- Dim 5: Customer RFM Segmentation (Built from Recognized Gold Sales)
            CREATE TABLE gold_dim_customer_rfm AS
            WITH anchor AS (
                SELECT MAX(order_date) AS max_order_date FROM gold_fct_sales_omnicanal
            ),
            cust_agg AS (
                SELECT
                    customer_id,
                    MIN(order_date) AS first_order_date,
                    MAX(
                        CASE WHEN is_financially_recognized = 1 THEN order_date END
                    ) AS last_recognized_order_date,
                    COUNT(
                        DISTINCT CASE WHEN is_financially_recognized = 1 THEN order_id END
                    ) AS frequency_orders,
                    ROUND(SUM(net_invoiced_revenue_brl), 2) AS monetary_net_brl,
                    SUM(
                        CASE WHEN channel = 'ecommerce' THEN 1 ELSE 0 END
                    ) AS ecom_items,
                    SUM(
                        CASE WHEN channel = 'physical_store' THEN 1 ELSE 0 END
                    ) AS store_items
                FROM gold_fct_sales_omnicanal
                GROUP BY customer_id
            ),
            scored AS (
                SELECT
                    c.customer_id,
                    c.first_order_date,
                    c.last_recognized_order_date,
                    CASE
                        WHEN c.last_recognized_order_date IS NOT NULL
                            THEN CAST(
                                julianday(a.max_order_date)
                                - julianday(c.last_recognized_order_date)
                                AS INTEGER
                            )
                        ELSE 999
                    END AS recency_days,
                    c.frequency_orders,
                    c.monetary_net_brl,
                    CASE
                        WHEN c.ecom_items >= c.store_items THEN 'ecommerce'
                        ELSE 'physical_store'
                    END AS primary_channel
                FROM cust_agg AS c
                CROSS JOIN anchor AS a
            )
            SELECT
                customer_id,
                first_order_date,
                last_recognized_order_date,
                recency_days,
                frequency_orders,
                monetary_net_brl,
                primary_channel,
                CASE
                    WHEN frequency_orders = 0 THEN 'Lost / Canceled Only'
                    WHEN recency_days <= 30
                     AND frequency_orders >= 3
                     AND monetary_net_brl >= 800 THEN 'Champions'
                    WHEN recency_days <= 60 AND frequency_orders >= 2 THEN 'Loyal'
                    WHEN recency_days <= 45 AND frequency_orders = 1 THEN 'Potential'
                    WHEN recency_days > 60 THEN 'At Risk'
                    ELSE 'Regular'
                END AS rfm_segment
            FROM scored;

            -- Fact 2: Daily Inventory Health & Retail Anomalies
            CREATE TABLE gold_fct_inventory_daily AS
            SELECT
                inv.snapshot_date,
                inv.store_id,
                inv.product_id,
                p.category,
                p.abc_class,
                inv.system_stock_qty,
                inv.avg_daily_sales_qty,
                CASE
                    WHEN inv.avg_daily_sales_qty > 0
                        THEN ROUND(inv.system_stock_qty / inv.avg_daily_sales_qty, 1)
                    ELSE 0.0
                END AS days_of_supply,
                inv.days_since_last_sale,
                CASE WHEN inv.stockout_flag = 'True' THEN 1 ELSE 0 END AS stockout_flag,
                CASE WHEN inv.overstock_flag = 'True' THEN 1 ELSE 0 END AS overstock_flag,
                CASE
                    WHEN inv.phantom_inventory_flag = 'True' THEN 1
                    ELSE 0
                END AS phantom_inventory_flag,
                ROUND(inv.system_stock_qty * p.unit_cost_brl, 2) AS stock_value_at_cost_brl,
                CASE
                    WHEN inv.stockout_flag = 'True' AND p.abc_class = 'A'
                        THEN ROUND(inv.avg_daily_sales_qty * p.list_price_brl * 7, 2)
                    ELSE 0.0
                END AS estimated_7d_lost_revenue_brl
            FROM bronze_inventory_daily_snapshots AS inv
            INNER JOIN gold_dim_product_scd2 AS p
                ON inv.product_id = p.product_id
                AND inv.snapshot_date >= p.effective_from
                AND inv.snapshot_date <= COALESCE(p.effective_to, '9999-12-31');

            -- Fact 3: Sell-In Purchases & Supplier OTIF Performance
            CREATE TABLE gold_fct_sell_in_purchases AS
            SELECT
                d.delivery_id,
                d.purchase_order_id,
                d.supplier_id,
                s.supplier_name,
                d.destination_store_id,
                st.channel AS destination_channel,
                d.product_id,
                p.product_version_sk,
                p.category,
                p.abc_class,
                d.po_date,
                d.expected_delivery_date,
                d.delivery_date,
                CAST(julianday(d.delivery_date) - julianday(d.po_date) AS INTEGER)
                    AS lead_time_days,
                CAST(
                    julianday(d.delivery_date) - julianday(d.expected_delivery_date) AS INTEGER
                ) AS delay_days,
                d.ordered_qty,
                d.received_qty,
                (d.ordered_qty - d.received_qty) AS shortage_qty,
                ROUND(CAST(d.received_qty AS REAL) / d.ordered_qty, 4) AS fill_rate_pct,
                d.unit_cost_brl,
                ROUND(d.ordered_qty * d.unit_cost_brl, 2) AS purchase_order_amount_brl,
                ROUND(d.received_qty * d.unit_cost_brl, 2) AS received_amount_brl,
                ROUND((d.ordered_qty - d.received_qty) * d.unit_cost_brl, 2)
                    AS shortage_amount_brl,
                CASE WHEN d.on_time_flag = 'True' THEN 1 ELSE 0 END AS on_time_flag,
                CASE WHEN d.in_full_flag = 'True' THEN 1 ELSE 0 END AS in_full_flag,
                CASE WHEN d.otif_flag = 'True' THEN 1 ELSE 0 END AS otif_flag
            FROM bronze_supplier_deliveries AS d
            INNER JOIN gold_dim_supplier AS s
                ON d.supplier_id = s.supplier_id
            INNER JOIN gold_dim_store AS st
                ON d.destination_store_id = st.store_id
            INNER JOIN gold_dim_product_scd2 AS p
                ON d.product_id = p.product_id
                AND d.po_date >= p.effective_from
                AND d.po_date <= COALESCE(p.effective_to, '9999-12-31');
            """
        )
        conn.commit()


def run_data_quality_assertions(conn: sqlite3.Connection) -> list[AssertionResult]:
    """Execute automated Dataform/dbt-equivalent Data Quality assertions."""
    checks: list[tuple[str, str, str]] = [
        (
            "unique_fct_sales_pk",
            """
            SELECT COUNT(*) FROM (
                SELECT order_id, order_item_seq
                FROM gold_fct_sales_omnicanal
                GROUP BY order_id, order_item_seq
                HAVING COUNT(*) > 1
            )
            """,
            "Duplicate (order_id, order_item_seq) rows in gold_fct_sales_omnicanal",
        ),
        (
            "not_null_gold_sales_keys",
            """
            SELECT COUNT(*) FROM gold_fct_sales_omnicanal
            WHERE order_id IS NULL
               OR order_date IS NULL
               OR store_id IS NULL
               OR product_version_sk IS NULL
            """,
            "Null dimensional keys in gold_fct_sales_omnicanal",
        ),
        (
            "referential_integrity_store",
            """
            SELECT COUNT(*) FROM gold_fct_sales_omnicanal f
            LEFT JOIN gold_dim_store s ON f.store_id = s.store_id
            WHERE s.store_id IS NULL
            """,
            "Orphan store_id references in gold_fct_sales_omnicanal",
        ),
        (
            "referential_integrity_product_scd2",
            """
            SELECT COUNT(*) FROM gold_fct_sales_omnicanal f
            LEFT JOIN gold_dim_product_scd2 p ON f.product_version_sk = p.product_version_sk
            WHERE p.product_version_sk IS NULL
            """,
            "Orphan product_version_sk references in gold_fct_sales_omnicanal",
        ),
        (
            "scd2_no_temporal_overlaps",
            """
            SELECT COUNT(*) FROM gold_dim_product_scd2 a
            INNER JOIN gold_dim_product_scd2 b
                ON a.product_id = b.product_id
               AND a.product_version_sk < b.product_version_sk
               AND a.effective_from <= COALESCE(b.effective_to, '9999-12-31')
               AND COALESCE(a.effective_to, '9999-12-31') >= b.effective_from
            """,
            "Overlapping SCD2 date windows detected in gold_dim_product_scd2",
        ),
        (
            "scd2_single_current_row_per_sku",
            """
            SELECT COUNT(*) FROM (
                SELECT product_id, SUM(is_current) AS current_cnt
                FROM gold_dim_product_scd2
                GROUP BY product_id
                HAVING current_cnt != 1
            )
            """,
            "Expected exactly 1 is_current=1 row per product_id",
        ),
        (
            "margin_bounded_by_net_revenue",
            """
            SELECT COUNT(*) FROM gold_fct_sales_omnicanal
            WHERE is_financially_recognized = 1
              AND historical_gross_margin_brl > net_invoiced_revenue_brl + 0.01
            """,
            "Historical gross margin cannot exceed net invoiced revenue",
        ),
        (
            "inventory_non_negative_stock",
            """
            SELECT COUNT(*) FROM gold_fct_inventory_daily
            WHERE system_stock_qty < 0 OR stock_value_at_cost_brl < 0
            """,
            "Negative inventory quantities or values found",
        ),
        (
            "unique_sell_in_delivery_pk",
            """
            SELECT COUNT(*) FROM (
                SELECT delivery_id
                FROM gold_fct_sell_in_purchases
                GROUP BY delivery_id
                HAVING COUNT(*) > 1
            )
            """,
            "Duplicate delivery_id rows in gold_fct_sell_in_purchases",
        ),
        (
            "referential_integrity_sell_in_supplier",
            """
            SELECT COUNT(*) FROM gold_fct_sell_in_purchases f
            LEFT JOIN gold_dim_supplier s ON f.supplier_id = s.supplier_id
            WHERE s.supplier_id IS NULL
            """,
            "Orphan supplier_id references in gold_fct_sell_in_purchases",
        ),
        (
            "referential_integrity_sell_in_store",
            """
            SELECT COUNT(*) FROM gold_fct_sell_in_purchases f
            LEFT JOIN gold_dim_store s ON f.destination_store_id = s.store_id
            WHERE s.store_id IS NULL
            """,
            "Orphan destination_store_id references in gold_fct_sell_in_purchases",
        ),
        (
            "sell_in_fill_rate_bounds",
            """
            SELECT COUNT(*) FROM gold_fct_sell_in_purchases
            WHERE fill_rate_pct <= 0 OR fill_rate_pct > 1.0001 OR shortage_qty < 0
            """,
            "Invalid fill_rate_pct or negative shortage_qty in gold_fct_sell_in_purchases",
        ),
        (
            "facts_dates_present_in_dim_date",
            """
            SELECT (
                (SELECT COUNT(*) FROM gold_fct_sales_omnicanal f
                 LEFT JOIN gold_dim_date_retail d ON f.order_date = d.date_key
                 WHERE d.date_key IS NULL)
                +
                (SELECT COUNT(*) FROM gold_fct_sell_in_purchases s
                 LEFT JOIN gold_dim_date_retail d ON s.delivery_date = d.date_key
                 WHERE d.date_key IS NULL)
            )
            """,
            "Fact dates missing in gold_dim_date_retail",
        ),
    ]

    results: list[AssertionResult] = []
    for name, sql, detail in checks:
        violations = int(conn.execute(sql).fetchone()[0])
        results.append(
            AssertionResult(
                name=name,
                passed=(violations == 0),
                violations=violations,
                detail=detail if violations > 0 else "OK",
            )
        )
    return results


def audit_local_warehouse(db_path: Path) -> WarehouseAuditReport:
    """Compute P&L reconciliation, SCD2 margin proof, inventory, sell-in OTIF, and DQ checks."""
    with sqlite3.connect(db_path) as conn:
        sales_row = conn.execute(
            """
            SELECT
                COUNT(*),
                ROUND(SUM(gross_captured_revenue_brl), 2),
                ROUND(SUM(canceled_returned_gross_brl), 2),
                ROUND(SUM(recognized_discount_brl), 2),
                ROUND(SUM(tax_brl), 2),
                ROUND(SUM(net_invoiced_revenue_brl), 2),
                ROUND(SUM(historical_cogs_brl), 2),
                ROUND(SUM(historical_gross_margin_brl), 2),
                ROUND(SUM(naive_scd1_cogs_brl), 2),
                ROUND(SUM(naive_scd1_margin_brl), 2)
            FROM gold_fct_sales_omnicanal
            """
        ).fetchone()

        latest_inv_date = conn.execute(
            "SELECT MAX(snapshot_date) FROM gold_fct_inventory_daily"
        ).fetchone()[0]
        inv_total_rows = int(
            conn.execute("SELECT COUNT(*) FROM gold_fct_inventory_daily").fetchone()[0]
        )
        inv_row = conn.execute(
            """
            SELECT
                COUNT(DISTINCT CASE WHEN stockout_flag = 1 AND abc_class = 'A' THEN product_id END),
                ROUND(SUM(estimated_7d_lost_revenue_brl), 2),
                SUM(CASE WHEN phantom_inventory_flag = 1 THEN 1 ELSE 0 END),
                ROUND(
                    SUM(
                        CASE
                            WHEN overstock_flag = 1 THEN stock_value_at_cost_brl
                            ELSE 0.0
                        END
                    ),
                    2
                )
            FROM gold_fct_inventory_daily
            WHERE snapshot_date = ?
            """,
            (latest_inv_date,),
        ).fetchone()

        sell_in_row = conn.execute(
            """
            SELECT
                COUNT(*),
                ROUND(SUM(received_amount_brl), 2),
                ROUND(SUM(shortage_amount_brl), 2),
                ROUND(AVG(otif_flag) * 100, 2),
                ROUND(AVG(fill_rate_pct) * 100, 2),
                ROUND(AVG(lead_time_days), 1)
            FROM gold_fct_sell_in_purchases
            """
        ).fetchone()

        critical_suppliers = int(
            conn.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT supplier_id
                    FROM gold_fct_sell_in_purchases
                    GROUP BY supplier_id
                    HAVING AVG(otif_flag) < 0.70
                )
                """
            ).fetchone()[0]
        )
        suppliers_count = int(
            conn.execute("SELECT COUNT(*) FROM gold_dim_supplier").fetchone()[0]
        )
        customers_rfm_count = int(
            conn.execute("SELECT COUNT(*) FROM gold_dim_customer_rfm").fetchone()[0]
        )
        retail_dates_count = int(
            conn.execute("SELECT COUNT(*) FROM gold_dim_date_retail").fetchone()[0]
        )

        assertions = run_data_quality_assertions(conn)

    gross_cap = float(sales_row[1] or 0.0)
    canceled_ret = float(sales_row[2] or 0.0)
    rec_disc = float(sales_row[3] or 0.0)
    tax = float(sales_row[4] or 0.0)
    net_inv = float(sales_row[5] or 0.0)
    reconciliation_diff = round((gross_cap - canceled_ret - rec_disc - tax) - net_inv, 2)

    scd2_cogs = float(sales_row[6] or 0.0)
    scd2_margin = float(sales_row[7] or 0.0)
    scd1_cogs = float(sales_row[8] or 0.0)
    scd1_margin = float(sales_row[9] or 0.0)
    distortion = round(scd2_margin - scd1_margin, 2)

    return WarehouseAuditReport(
        db_path=db_path,
        sales_rows=int(sales_row[0] or 0),
        inventory_rows=inv_total_rows,
        sell_in_rows=int(sell_in_row[0] or 0),
        suppliers_count=suppliers_count,
        customers_rfm_count=customers_rfm_count,
        retail_dates_count=retail_dates_count,
        gross_captured_revenue_brl=gross_cap,
        canceled_returned_gross_brl=canceled_ret,
        recognized_discount_brl=rec_disc,
        tax_brl=tax,
        net_invoiced_revenue_brl=net_inv,
        reconciliation_diff_brl=reconciliation_diff,
        scd2_historical_cogs_brl=scd2_cogs,
        scd2_historical_margin_brl=scd2_margin,
        scd1_naive_cogs_brl=scd1_cogs,
        scd1_naive_margin_brl=scd1_margin,
        scd2_vs_scd1_margin_distortion_brl=distortion,
        curve_a_stockout_skus=int(inv_row[0] or 0),
        estimated_7d_lost_revenue_brl=float(inv_row[1] or 0.0),
        phantom_inventory_events=int(inv_row[2] or 0),
        overstock_capital_brl=float(inv_row[3] or 0.0),
        sell_in_total_received_brl=float(sell_in_row[1] or 0.0),
        sell_in_shortage_amount_brl=float(sell_in_row[2] or 0.0),
        sell_in_otif_rate_pct=float(sell_in_row[3] or 0.0),
        sell_in_avg_fill_rate_pct=float(sell_in_row[4] or 0.0),
        sell_in_avg_lead_time_days=float(sell_in_row[5] or 0.0),
        critical_suppliers_below_70_otif=critical_suppliers,
        assertions=assertions,
    )


GOLD_EXPORT_SPEC: list[tuple[str, str, str, list[str]]] = [
    ("dim_store", "gold_dim_store", "dimension", ["store_id"]),
    ("dim_supplier", "gold_dim_supplier", "dimension", ["supplier_id"]),
    ("dim_product_scd2", "gold_dim_product_scd2", "dimension", ["product_version_sk"]),
    ("dim_customer_rfm", "gold_dim_customer_rfm", "dimension", ["customer_id"]),
    ("dim_date_retail", "gold_dim_date_retail", "dimension", ["date_key"]),
    (
        "fct_sales_omnicanal",
        "gold_fct_sales_omnicanal",
        "fact",
        ["order_id", "order_item_seq"],
    ),
    (
        "fct_inventory_daily",
        "gold_fct_inventory_daily",
        "fact",
        ["snapshot_date", "store_id", "product_id"],
    ),
    ("fct_sell_in_purchases", "gold_fct_sell_in_purchases", "fact", ["delivery_id"]),
]


def _try_export_gold_parquet(csv_path: Path) -> str | None:
    try:
        import pyarrow.csv as pv_csv  # type: ignore[import-not-found]
        import pyarrow.parquet as pq  # type: ignore[import-not-found]
    except ImportError:
        return None

    parquet_path = csv_path.with_suffix(".parquet")
    table = pv_csv.read_csv(csv_path)
    pq.write_table(table, parquet_path)
    return parquet_path.name


def export_gold_marts(db_path: Path, gold_dir: Path) -> GoldExportSummary:
    """Export all 8 Gold Star Schema tables to CSV (+ optional Parquet) and manifest.json."""
    gold_dir.mkdir(parents=True, exist_ok=True)
    artifacts: list[GoldExportArtifact] = []
    parquet_enabled = False

    with sqlite3.connect(db_path) as conn:
        for export_name, sql_table, role, pk in GOLD_EXPORT_SPEC:
            cursor = conn.execute(f"SELECT * FROM {sql_table}")
            cols = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall()

            csv_path = gold_dir / f"{export_name}.csv"
            with csv_path.open("w", encoding="utf-8", newline="") as fh:
                writer = csv.writer(fh)
                writer.writerow(cols)
                writer.writerows(rows)

            pq_name = _try_export_gold_parquet(csv_path)
            if pq_name is not None:
                parquet_enabled = True

            artifacts.append(
                GoldExportArtifact(
                    name=export_name,
                    role=role,
                    primary_key=pk,
                    rows=len(rows),
                    csv_file=csv_path.name,
                    parquet_file=pq_name,
                )
            )

    manifest_path = gold_dir / "manifest.json"
    manifest_payload = {
        "exported_at_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "source_db": str(db_path),
        "parquet_enabled": parquet_enabled,
        "tables": [
            {
                "name": art.name,
                "role": art.role,
                "primary_key": art.primary_key,
                "rows": art.rows,
                "csv_file": art.csv_file,
                "parquet_file": art.parquet_file,
            }
            for art in artifacts
        ],
    }
    manifest_path.write_text(
        json.dumps(manifest_payload, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )

    return GoldExportSummary(
        gold_dir=gold_dir,
        manifest_path=manifest_path,
        artifacts=artifacts,
        parquet_enabled=parquet_enabled,
    )
