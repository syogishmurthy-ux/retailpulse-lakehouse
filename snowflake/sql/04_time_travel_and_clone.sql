-- Time Travel, UNDROP and zero-copy clone: Snowflake features interviewers love to ask about
USE WAREHOUSE retailpulse_wh;
USE DATABASE retailpulse;

-- 1. Oops: someone deletes data
DELETE FROM silver.sales_events WHERE store_id = 'S001';

-- 2. Time Travel: read the table as it was 2 minutes ago (default retention: 1 day)
SELECT COUNT(*) AS rows_before_delete FROM silver.sales_events AT (OFFSET => -120);

-- 3. Restore the deleted rows from the past version
INSERT INTO silver.sales_events
WITH table_two_minutes_ago AS (
    SELECT * FROM silver.sales_events AT (OFFSET => -120)
)
SELECT * FROM table_two_minutes_ago WHERE store_id = 'S001';

-- 4. UNDROP: a dropped table comes back
DROP TABLE silver.sales_events;
UNDROP TABLE silver.sales_events;

-- 5. Zero-copy clone: a full SIT copy of the database in seconds; no data is copied until either side changes
CREATE OR REPLACE DATABASE retailpulse_sit CLONE retailpulse;

-- 6. What did all this cost? Credits per warehouse over the last day
SELECT warehouse_name, SUM(credits_used) AS credits_used
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -1, CURRENT_TIMESTAMP())
GROUP BY warehouse_name;
