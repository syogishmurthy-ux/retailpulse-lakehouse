-- Product dimension: one row per version; the first version is valid from the beginning of time
WITH product_versions AS (
    SELECT * FROM {{ ref('stg_product_versions') }}
),

first_version_per_product AS (
    SELECT
        product_id,
        MIN(sequence_number) AS first_sequence_number
    FROM product_versions
    GROUP BY product_id
)

SELECT
    concat(product_versions.product_id, '-', product_versions.sequence_number) AS product_version_key,
    product_versions.product_id,
    product_versions.product_name,
    product_versions.category,
    product_versions.supplier_id,
    product_versions.list_price,
    CASE
        WHEN product_versions.sequence_number = first_version_per_product.first_sequence_number
            THEN TIMESTAMP'1900-01-01 00:00:00'
        ELSE product_versions.valid_from
    END AS effective_from,
    COALESCE(product_versions.valid_to, TIMESTAMP'9999-12-31 00:00:00') AS effective_to,
    product_versions.is_current
FROM product_versions
INNER JOIN first_version_per_product
    ON product_versions.product_id = first_version_per_product.product_id
