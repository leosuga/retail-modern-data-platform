{{ config(materialized='table') }}

WITH anchor AS (
  SELECT MAX(order_date) AS max_order_date
  FROM {{ ref('fct_sales_omnicanal') }}
),
cust_agg AS (
  SELECT
    customer_id,
    MIN(order_date) AS first_order_date,
    MAX(CASE WHEN is_financially_recognized THEN order_date END) AS last_recognized_order_date,
    COUNT(DISTINCT CASE WHEN is_financially_recognized THEN order_id END) AS frequency_orders,
    ROUND(SUM(net_invoiced_revenue_brl), 2) AS monetary_net_brl,
    COUNTIF(channel = 'ecommerce') AS ecom_items,
    COUNTIF(channel = 'physical_store') AS store_items
  FROM {{ ref('fct_sales_omnicanal') }}
  GROUP BY customer_id
),
scored AS (
  SELECT
    c.customer_id,
    c.first_order_date,
    c.last_recognized_order_date,
    COALESCE(DATE_DIFF(a.max_order_date, c.last_recognized_order_date, DAY), 999) AS recency_days,
    c.frequency_orders,
    c.monetary_net_brl,
    CASE WHEN c.ecom_items >= c.store_items THEN 'ecommerce' ELSE 'physical_store' END
      AS primary_channel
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
    WHEN recency_days <= 30 AND frequency_orders >= 3 AND monetary_net_brl >= 800 THEN 'Champions'
    WHEN recency_days <= 60 AND frequency_orders >= 2 THEN 'Loyal'
    WHEN recency_days <= 45 AND frequency_orders = 1 THEN 'Potential'
    WHEN recency_days > 60 THEN 'At Risk'
    ELSE 'Regular'
  END AS rfm_segment
FROM scored
