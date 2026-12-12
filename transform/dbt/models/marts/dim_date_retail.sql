{{ config(materialized='table') }}

WITH bounds AS (
  SELECT
    LEAST(
      (SELECT MIN(CAST(order_date AS DATE)) FROM {{ source('retail_bronze', 'order_headers') }}),
      (SELECT MIN(CAST(po_date AS DATE)) FROM {{ source('retail_bronze', 'supplier_deliveries') }})
    ) AS min_date,
    GREATEST(
      (SELECT MAX(CAST(order_date AS DATE)) FROM {{ source('retail_bronze', 'order_headers') }}),
      (SELECT MAX(CAST(delivery_date AS DATE)) FROM {{ source('retail_bronze', 'supplier_deliveries') }}),
      (SELECT MAX(CAST(snapshot_date AS DATE)) FROM {{ source('retail_bronze', 'inventory_daily_snapshots') }})
    ) AS max_date
)
SELECT
  date_key,
  EXTRACT(YEAR FROM date_key) AS year,
  EXTRACT(MONTH FROM date_key) AS month,
  EXTRACT(DAY FROM date_key) AS day_of_month,
  CONCAT('Q', CAST(EXTRACT(QUARTER FROM date_key) AS STRING)) AS fiscal_quarter,
  CAST(FLOOR((EXTRACT(DAYOFYEAR FROM date_key) - 1) / 7) + 1 AS INT64) AS nrf_454_week,
  EXTRACT(DAYOFWEEK FROM date_key) AS day_of_week,
  FORMAT_DATE('%A', date_key) AS day_name,
  EXTRACT(DAYOFWEEK FROM date_key) IN (1, 7) AS is_weekend,
  (EXTRACT(DAY FROM date_key) <= 7 OR EXTRACT(MONTH FROM date_key) = 11) AS is_promotional_week
FROM bounds, UNNEST(GENERATE_DATE_ARRAY(bounds.min_date, bounds.max_date)) AS date_key
