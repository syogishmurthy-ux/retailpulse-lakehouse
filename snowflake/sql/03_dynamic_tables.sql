-- Gold with DYNAMIC TABLES: declare the query and how fresh it must be; Snowflake refreshes it
-- (incrementally when it can). Same idea as Databricks materialized views.
USE WAREHOUSE retailpulse_wh;
USE DATABASE retailpulse;

-- Product history (SCD2) from the raw CDC feed, with the self-join pattern
CREATE OR REPLACE DYNAMIC TABLE silver.product_history
    TARGET_LAG = '30 minutes'
    WAREHOUSE = retailpulse_wh
AS
WITH distinct_changes AS (
    SELECT DISTINCT
        record:product_id::STRING AS product_id,
        record:operation::STRING AS operation,
        record:sequence_number::INTEGER AS sequence_number,
        record:product_name::STRING AS product_name,
        record:category::STRING AS category,
        record:unit_price::NUMBER(10, 2) AS unit_price,
        record:changed_at::TIMESTAMP_TZ AS changed_at
    FROM raw.product_changes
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

-- Revenue per store per day, refreshed within 10 minutes of new silver rows
CREATE OR REPLACE DYNAMIC TABLE gold.daily_store_sales
    TARGET_LAG = '10 minutes'
    WAREHOUSE = retailpulse_wh
AS
WITH store_day_totals AS (
    SELECT
        sale_date,
        store_id,
        COUNT(*) AS sale_count,
        SUM(quantity) AS units_sold,
        SUM(sales_amount) AS revenue
    FROM silver.sales_events
    GROUP BY sale_date, store_id
),

stores AS (
    SELECT DISTINCT
        record:store_id::STRING AS store_id,
        record:store_name::STRING AS store_name,
        record:region::STRING AS region
    FROM raw.stores
)

SELECT
    store_day_totals.sale_date,
    stores.store_name,
    stores.region,
    store_day_totals.sale_count,
    store_day_totals.units_sold,
    store_day_totals.revenue
FROM store_day_totals
INNER JOIN stores
    ON store_day_totals.store_id = stores.store_id;

-- How each dynamic table refreshes: INCREMENTAL or FULL, and why
SELECT name, refresh_mode, refresh_mode_reason, target_lag
FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLES())
WHERE schema_name IN ('SILVER', 'GOLD');
