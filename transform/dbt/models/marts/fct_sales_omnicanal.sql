{{
  config(
    materialized='incremental',
    unique_key=['order_id', 'order_item_seq'],
    incremental_strategy='merge',
    partition_by={
      'field': 'order_date',
      'data_type': 'date',
      'granularity': 'day'
    },
    cluster_by=['store_id', 'product_id'],
    require_partition_filter=true
  )
}}

WITH orders_joined AS (
  SELECT
    h.order_id,
    i.order_item_seq,
    h.customer_id,
    h.store_id,
    h.channel,
    h.order_status,
    CAST(h.order_date AS DATE) AS order_date,
    i.product_id,
    i.quantity,
    i.gross_unit_price_brl,
    i.discount_brl,
    i.tax_rate,
    h.order_status IN ('delivered', 'invoiced') AS is_financially_recognized
  FROM {{ source('retail_bronze', 'order_headers') }} AS h
  INNER JOIN {{ source('retail_bronze', 'order_items') }} AS i
    ON h.order_id = i.order_id
  {% if is_incremental() %}
  WHERE CAST(h.order_date AS DATE) >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
  {% endif %}
)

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
  ROUND(o.discount_brl, 2) AS discount_brl,
  CASE
    WHEN o.is_financially_recognized
      THEN ROUND((o.quantity * o.gross_unit_price_brl - o.discount_brl) * o.tax_rate, 2)
    ELSE 0
  END AS tax_brl,
  CASE
    WHEN o.is_financially_recognized
      THEN ROUND((o.quantity * o.gross_unit_price_brl - o.discount_brl) * (1 - o.tax_rate), 2)
    ELSE 0
  END AS net_invoiced_revenue_brl,
  CASE
    WHEN o.is_financially_recognized
      THEN ROUND(o.quantity * p.unit_cost_brl, 2)
    ELSE 0
  END AS historical_cogs_brl,
  CASE
    WHEN o.is_financially_recognized
      THEN ROUND(
        (o.quantity * o.gross_unit_price_brl - o.discount_brl) * (1 - o.tax_rate)
        - (o.quantity * p.unit_cost_brl),
        2
      )
    ELSE 0
  END AS historical_gross_margin_brl
FROM orders_joined AS o
INNER JOIN {{ ref('dim_product_scd2') }} AS p
  ON o.product_id = p.product_id
  AND o.order_date >= p.effective_from
  AND o.order_date <= COALESCE(p.effective_to, DATE('9999-12-31'))
