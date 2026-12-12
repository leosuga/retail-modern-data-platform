{{
  config(
    materialized='incremental',
    unique_key='delivery_id',
    incremental_strategy='merge',
    partition_by={
      'field': 'delivery_date',
      'data_type': 'date',
      'granularity': 'day'
    },
    cluster_by=['supplier_id', 'product_id'],
    require_partition_filter=true
  )
}}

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
  CAST(d.po_date AS DATE) AS po_date,
  CAST(d.expected_delivery_date AS DATE) AS expected_delivery_date,
  CAST(d.delivery_date AS DATE) AS delivery_date,
  DATE_DIFF(CAST(d.delivery_date AS DATE), CAST(d.po_date AS DATE), DAY) AS lead_time_days,
  DATE_DIFF(CAST(d.delivery_date AS DATE), CAST(d.expected_delivery_date AS DATE), DAY) AS delay_days,
  CAST(d.ordered_qty AS INT64) AS ordered_qty,
  CAST(d.received_qty AS INT64) AS received_qty,
  CAST(d.ordered_qty - d.received_qty AS INT64) AS shortage_qty,
  ROUND(SAFE_DIVIDE(d.received_qty, d.ordered_qty), 4) AS fill_rate_pct,
  CAST(d.unit_cost_brl AS NUMERIC) AS unit_cost_brl,
  ROUND(d.ordered_qty * CAST(d.unit_cost_brl AS NUMERIC), 2) AS purchase_order_amount_brl,
  ROUND(d.received_qty * CAST(d.unit_cost_brl AS NUMERIC), 2) AS received_amount_brl,
  ROUND((d.ordered_qty - d.received_qty) * CAST(d.unit_cost_brl AS NUMERIC), 2) AS shortage_amount_brl,
  CAST(d.on_time_flag AS BOOL) AS on_time_flag,
  CAST(d.in_full_flag AS BOOL) AS in_full_flag,
  CAST(d.otif_flag AS BOOL) AS otif_flag
FROM {{ source('retail_bronze', 'supplier_deliveries') }} AS d
INNER JOIN {{ ref('dim_supplier') }} AS s
  ON d.supplier_id = s.supplier_id
INNER JOIN {{ ref('dim_store') }} AS st
  ON d.destination_store_id = st.store_id
INNER JOIN {{ ref('dim_product_scd2') }} AS p
  ON d.product_id = p.product_id
  AND CAST(d.po_date AS DATE) >= p.effective_from
  AND CAST(d.po_date AS DATE) <= COALESCE(p.effective_to, DATE('9999-12-31'))
{% if is_incremental() %}
WHERE CAST(d.delivery_date AS DATE) >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
{% endif %}
