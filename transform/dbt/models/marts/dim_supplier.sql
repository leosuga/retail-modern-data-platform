{{ config(materialized='table') }}

SELECT
  supplier_id,
  supplier_name,
  category_specialty,
  CAST(contract_lead_time_days AS INT64) AS contract_lead_time_days,
  CAST(payment_terms_days AS INT64) AS payment_terms_days,
  state
FROM {{ source('retail_bronze', 'suppliers') }}
