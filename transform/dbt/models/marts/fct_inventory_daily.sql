{{
  config(
    materialized='incremental',
    unique_key=['snapshot_date', 'store_id', 'product_id'],
    incremental_strategy='merge',
    partition_by={
      'field': 'snapshot_date',
      'data_type': 'date',
      'granularity': 'day'
    },
    cluster_by=['store_id', 'product_id'],
    require_partition_filter=true
  )
}}

SELECT
  CAST(inv.snapshot_date AS DATE) AS snapshot_date,
  inv.store_id,
  inv.product_id,
  p.category,
  p.abc_class,
  CAST(inv.system_stock_qty AS INT64) AS system_stock_qty,
  CAST(inv.avg_daily_sales_qty AS FLOAT64) AS avg_daily_sales_qty,
  ROUND(SAFE_DIVIDE(inv.system_stock_qty, NULLIF(inv.avg_daily_sales_qty, 0)), 1) AS days_of_supply,
  CAST(inv.days_since_last_sale AS INT64) AS days_since_last_sale,
  CAST(inv.stockout_flag AS BOOL) AS stockout_flag,
  CAST(inv.overstock_flag AS BOOL) AS overstock_flag,
  CAST(inv.phantom_inventory_flag AS BOOL) AS phantom_inventory_flag,
  ROUND(inv.system_stock_qty * p.unit_cost_brl, 2) AS stock_value_at_cost_brl,
  CASE
    WHEN inv.stockout_flag AND p.abc_class = 'A'
      THEN ROUND(inv.avg_daily_sales_qty * p.list_price_brl * 7, 2)
    ELSE 0
  END AS estimated_7d_lost_revenue_brl
FROM {{ source('retail_bronze', 'inventory_daily_snapshots') }} AS inv
INNER JOIN {{ ref('dim_product_scd2') }} AS p
  ON inv.product_id = p.product_id
  AND CAST(inv.snapshot_date AS DATE) >= p.effective_from
  AND CAST(inv.snapshot_date AS DATE) <= COALESCE(p.effective_to, DATE('9999-12-31'))
{% if is_incremental() %}
WHERE CAST(inv.snapshot_date AS DATE) >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
{% endif %}
