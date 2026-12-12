{{ config(materialized='table') }}

SELECT
  store_id,
  store_code,
  store_name,
  channel,
  region,
  state,
  city,
  CAST(opened_date AS DATE) AS opened_date,
  CAST(same_store_eligible AS BOOL) AS same_store_eligible
FROM {{ source('retail_bronze', 'stores') }}
