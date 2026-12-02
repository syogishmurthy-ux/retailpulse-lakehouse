-- Incremental silver with STREAMS + TASKS
-- A stream is a bookmark on a table: it returns only rows added since the last time it was consumed.
-- A task is a scheduled SQL statement. Together they are Snowflake's built-in incremental pipeline.
USE WAREHOUSE retailpulse_wh;
USE DATABASE retailpulse;

CREATE TABLE IF NOT EXISTS silver.sales_events (
    sale_event_id STRING,
    store_id STRING,
    product_id STRING,
    quantity INTEGER,
    unit_price NUMBER(10, 2),
    sales_amount NUMBER(12, 2),
    event_time TIMESTAMP_TZ,
    sale_date DATE,
    payment_type STRING,
    promo_code STRING,
    loyalty_phone STRING,
    ingested_at TIMESTAMP_LTZ
)
CLUSTER BY (sale_date, store_id);

-- APPEND_ONLY: we only care about new raw rows, not updates or deletes on the raw table
CREATE OR REPLACE STREAM raw.sales_events_stream ON TABLE raw.sales_events APPEND_ONLY = TRUE;

-- Every 5 minutes, only if the stream has new rows: validate, dedupe, insert new sale events
CREATE OR REPLACE TASK silver.load_sales_events
    WAREHOUSE = retailpulse_wh
    SCHEDULE = '5 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('raw.sales_events_stream')
AS
MERGE INTO silver.sales_events AS target
USING (
    WITH new_raw_sales AS (
        SELECT
            record:sale_event_id::STRING AS sale_event_id,
            record:store_id::STRING AS store_id,
            record:product_id::STRING AS product_id,
            record:quantity::INTEGER AS quantity,
            record:unit_price::NUMBER(10, 2) AS unit_price,
            record:event_time::TIMESTAMP_TZ AS event_time,
            record:payment_type::STRING AS payment_type,
            record:promo_code::STRING AS promo_code,
            record:loyalty_phone::STRING AS loyalty_phone,
            ingested_at
        FROM raw.sales_events_stream
    ),

    valid_distinct_sales AS (
        SELECT DISTINCT *
        FROM new_raw_sales
        WHERE store_id IS NOT NULL
          AND product_id IS NOT NULL
          AND quantity > 0
          AND unit_price > 0
    )

    SELECT
        sale_event_id,
        store_id,
        product_id,
        quantity,
        unit_price,
        quantity * unit_price AS sales_amount,
        event_time,
        event_time::DATE AS sale_date,
        payment_type,
        promo_code,
        loyalty_phone,
        ingested_at
    FROM valid_distinct_sales
) AS incoming
ON target.sale_event_id = incoming.sale_event_id
WHEN NOT MATCHED THEN INSERT (
    sale_event_id, store_id, product_id, quantity, unit_price, sales_amount,
    event_time, sale_date, payment_type, promo_code, loyalty_phone, ingested_at
) VALUES (
    incoming.sale_event_id, incoming.store_id, incoming.product_id, incoming.quantity, incoming.unit_price,
    incoming.sales_amount, incoming.event_time, incoming.sale_date, incoming.payment_type, incoming.promo_code,
    incoming.loyalty_phone, incoming.ingested_at
);

-- Tasks are created suspended; resume to start the schedule, or EXECUTE TASK to run once now
EXECUTE TASK silver.load_sales_events;
-- ALTER TASK silver.load_sales_events RESUME;

-- After the task runs, the stream is empty again: its offset moved forward inside the MERGE transaction
SELECT SYSTEM$STREAM_HAS_DATA('raw.sales_events_stream') AS stream_has_unprocessed_rows;
