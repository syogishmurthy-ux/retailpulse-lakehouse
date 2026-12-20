-- Sales fact, built incrementally: each run only processes sales ingested since the last run,
-- and MERGEs on sale_event_id so a rerun never duplicates rows
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='sale_event_id',
        liquid_clustered_by=['sale_date', 'store_id']
    )
}}

WITH new_sales AS (
    SELECT * FROM {{ ref('stg_sales_events') }}
    {% if is_incremental() %}
    WHERE ingested_at > (SELECT MAX(ingested_at) FROM {{ this }})
    {% endif %}
),

product_versions AS (
    SELECT * FROM {{ ref('dim_product') }}
)

SELECT
    new_sales.sale_event_id,
    new_sales.sale_date,
    new_sales.store_id,
    new_sales.product_id,
    product_versions.product_version_key,
    product_versions.category,
    new_sales.quantity,
    new_sales.unit_price,
    product_versions.list_price,
    new_sales.sales_amount,
    new_sales.payment_type,
    new_sales.promo_code,
    new_sales.event_time,
    new_sales.ingested_at
FROM new_sales
LEFT JOIN product_versions
    ON new_sales.product_id = product_versions.product_id
   AND new_sales.event_time >= product_versions.effective_from
   AND new_sales.event_time < product_versions.effective_to
