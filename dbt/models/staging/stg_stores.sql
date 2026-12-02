-- One row per store
WITH source_stores AS (
    SELECT * FROM {{ source('silver', 'stores') }}
)

SELECT
    store_id,
    store_name,
    city,
    region,
    CAST(opened_date AS DATE) AS opened_date
FROM source_stores
