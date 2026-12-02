-- One row per shipment, latest status
WITH source_shipments AS (
    SELECT * FROM {{ source('silver', 'shipments_current') }}
)

SELECT
    shipment_id,
    supplier_id,
    store_id,
    product_id,
    quantity,
    status,
    expected_at,
    delivered_at,
    is_delivered,
    is_on_time,
    delay_hours
FROM source_shipments
