-- Load: PUT uploads local files to the stage, COPY INTO loads each file exactly once
-- (Snowflake remembers loaded files for 64 days: the same idea as an Auto Loader checkpoint)
USE WAREHOUSE retailpulse_wh;
USE DATABASE retailpulse;

PUT file://data/sales_events/*.json @raw.landing/sales_events/ AUTO_COMPRESS = TRUE;
PUT file://data/product_changes/*.json @raw.landing/product_changes/ AUTO_COMPRESS = TRUE;
PUT file://data/shipment_updates/*.json @raw.landing/shipment_updates/ AUTO_COMPRESS = TRUE;
PUT file://data/stores/*.json @raw.landing/stores/ AUTO_COMPRESS = TRUE;

COPY INTO raw.sales_events
FROM (SELECT $1, METADATA$FILENAME, CURRENT_TIMESTAMP() FROM @raw.landing/sales_events/);

COPY INTO raw.product_changes
FROM (SELECT $1, METADATA$FILENAME, CURRENT_TIMESTAMP() FROM @raw.landing/product_changes/);

COPY INTO raw.shipment_updates
FROM (SELECT $1, METADATA$FILENAME, CURRENT_TIMESTAMP() FROM @raw.landing/shipment_updates/);

COPY INTO raw.stores
FROM (SELECT $1, METADATA$FILENAME, CURRENT_TIMESTAMP() FROM @raw.landing/stores/);

SELECT COUNT(*) AS raw_sales_rows FROM raw.sales_events;
