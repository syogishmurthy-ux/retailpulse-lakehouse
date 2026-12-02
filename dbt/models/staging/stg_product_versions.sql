-- One row per product version (SCD2 history from silver)
WITH source_product_history AS (
    SELECT * FROM {{ source('silver', 'product_history') }}
)

SELECT
    product_id,
    sequence_number,
    product_name,
    category,
    supplier_id,
    unit_price AS list_price,
    valid_from,
    valid_to,
    is_current
FROM source_product_history
