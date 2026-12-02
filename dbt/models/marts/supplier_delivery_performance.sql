-- On-time delivery rate per supplier
WITH delivered_shipments AS (
    SELECT * FROM {{ ref('stg_shipments') }}
    WHERE is_delivered = true
),

supplier_totals AS (
    SELECT
        supplier_id,
        COUNT(*) AS delivered_shipment_count,
        SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) AS on_time_shipment_count
    FROM delivered_shipments
    GROUP BY supplier_id
)

SELECT
    supplier_id,
    delivered_shipment_count,
    on_time_shipment_count,
    ROUND(100.0 * on_time_shipment_count / delivered_shipment_count, 1) AS on_time_percentage
FROM supplier_totals
