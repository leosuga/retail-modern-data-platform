{{ config(materialized='table') }}

SELECT
  product_version_sk,
  product_id,
  sku_code,
  product_name,
  category,
  abc_class,
  CAST(list_price_brl AS NUMERIC) AS list_price_brl,
  CAST(unit_cost_brl AS NUMERIC) AS unit_cost_brl,
  CAST(effective_from AS DATE) AS effective_from,
  SAFE_CAST(NULLIF(CAST(effective_to AS STRING), '') AS DATE) AS effective_to,
  CAST(is_current AS BOOL) AS is_current
FROM {{ source('retail_bronze', 'product_cost_history') }}
