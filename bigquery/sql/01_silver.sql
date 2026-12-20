-- Silver in BigQuery: same rules as Databricks notebook 04, in plain CTE SQL.
-- Run in the console with the default project set, or: bq query --use_legacy_sql=false < bigquery/sql/01_silver.sql

-- Sales: exact duplicates removed, invalid rows dropped, typed; partitioned by day and clustered by store
CREATE OR REPLACE TABLE retailpulse_silver.sales_events
PARTITION BY sale_date
CLUSTER BY store_id, product_id
AS
WITH distinct_sales AS (
    SELECT DISTINCT
        sale_event_id,
        store_id,
        product_id,
        quantity,
        unit_price,
        event_time,
        payment_type,
        promo_code,
        loyalty_phone
    FROM retailpulse_raw.sales_events
),

valid_sales AS (
    SELECT *
    FROM distinct_sales
    WHERE store_id IS NOT NULL
      AND product_id IS NOT NULL
      AND quantity > 0
      AND unit_price > 0
)

SELECT
    sale_event_id,
    store_id,
    product_id,
    CAST(quantity AS INT64) AS quantity,
    CAST(unit_price AS NUMERIC) AS unit_price,
    CAST(quantity AS INT64) * CAST(unit_price AS NUMERIC) AS sales_amount,
    CAST(event_time AS TIMESTAMP) AS event_time,
    DATE(CAST(event_time AS TIMESTAMP)) AS sale_date,
    payment_type,
    promo_code,
    loyalty_phone
FROM valid_sales;

-- Shipments: keep the row with the newest status_time per shipment
CREATE OR REPLACE TABLE retailpulse_silver.shipments_current
CLUSTER BY supplier_id
AS
WITH typed_updates AS (
    SELECT DISTINCT
        shipment_id,
        supplier_id,
        store_id,
        product_id,
        CAST(quantity AS INT64) AS quantity,
        status,
        CAST(status_time AS TIMESTAMP) AS status_time,
        CAST(expected_at AS TIMESTAMP) AS expected_at,
        CAST(delivered_at AS TIMESTAMP) AS delivered_at
    FROM retailpulse_raw.shipment_updates
),

latest_status_time AS (
    SELECT
        shipment_id,
        MAX(status_time) AS latest_status_time
    FROM typed_updates
    GROUP BY shipment_id
)

SELECT
    typed_updates.*,
    typed_updates.status = 'DELIVERED' AS is_delivered,
    typed_updates.delivered_at <= typed_updates.expected_at AS is_on_time,
    TIMESTAMP_DIFF(typed_updates.delivered_at, typed_updates.expected_at, MINUTE) / 60 AS delay_hours
FROM typed_updates
INNER JOIN latest_status_time
    ON typed_updates.shipment_id = latest_status_time.shipment_id
   AND typed_updates.status_time = latest_status_time.latest_status_time;

-- Products: SCD Type 2 history built with a self-join (each version ends where the next one starts)
CREATE OR REPLACE TABLE retailpulse_silver.product_history
CLUSTER BY product_id
AS
WITH distinct_changes AS (
    SELECT DISTINCT
        product_id,
        operation,
        sequence_number,
        product_name,
        category,
        supplier_id,
        CAST(unit_price AS NUMERIC) AS unit_price,
        CAST(changed_at AS TIMESTAMP) AS changed_at
    FROM retailpulse_raw.product_changes
),

next_sequence_per_change AS (
    SELECT
        current_change.product_id,
        current_change.sequence_number,
        MIN(later_change.sequence_number) AS next_sequence_number
    FROM distinct_changes AS current_change
    LEFT JOIN distinct_changes AS later_change
        ON current_change.product_id = later_change.product_id
       AND later_change.sequence_number > current_change.sequence_number
    GROUP BY current_change.product_id, current_change.sequence_number
)

SELECT
    distinct_changes.product_id,
    distinct_changes.product_name,
    distinct_changes.category,
    distinct_changes.supplier_id,
    distinct_changes.unit_price,
    distinct_changes.sequence_number,
    distinct_changes.changed_at AS valid_from,
    next_change.changed_at AS valid_to,
    next_sequence_per_change.next_sequence_number IS NULL AS is_current
FROM distinct_changes
INNER JOIN next_sequence_per_change
    ON distinct_changes.product_id = next_sequence_per_change.product_id
   AND distinct_changes.sequence_number = next_sequence_per_change.sequence_number
LEFT JOIN distinct_changes AS next_change
    ON next_sequence_per_change.product_id = next_change.product_id
   AND next_sequence_per_change.next_sequence_number = next_change.sequence_number
WHERE distinct_changes.operation <> 'DELETE';
