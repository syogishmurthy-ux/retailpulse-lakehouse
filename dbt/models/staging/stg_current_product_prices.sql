-- Current version of each product: the input the dbt snapshot tracks over time
WITH product_versions AS (
    SELECT * FROM {{ ref('stg_product_versions') }}
)

SELECT
    product_id,
    product_name,
    category,
    supplier_id,
    list_price
FROM product_versions
WHERE is_current = true
