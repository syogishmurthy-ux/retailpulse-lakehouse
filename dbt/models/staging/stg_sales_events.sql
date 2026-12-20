-- One row per valid, deduplicated sale event
WITH source_sales AS (
    SELECT * FROM {{ source('silver', 'sales_events') }}
)

SELECT
    sale_event_id,
    store_id,
    product_id,
    quantity,
    unit_price,
    sales_amount,
    event_time,
    sale_date,
    payment_type,
    promo_code,
    _ingested_at AS ingested_at
FROM source_sales
