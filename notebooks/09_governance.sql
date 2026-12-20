-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 09 · Governance: who can see what
-- MAGIC **Simple picture:** Unity Catalog is the building's security desk. **Grants** decide which rooms you can enter. A **column mask** blurs one column (the phone number) for people without clearance. A **row filter** hides rows: the South manager only sees South stores.
-- MAGIC
-- MAGIC **Interview words:** least privilege, grants on catalog / schema / table, column masks, row filters, ABAC with tags, PII minimisation, lineage and audit logs.
-- MAGIC
-- MAGIC **PII design in this project:** `loyalty_phone` exists in bronze and silver only. Gold never carries it (data minimisation), so most users never touch PII at all.
-- MAGIC
-- MAGIC Run this after gold is built: `CREATE OR REPLACE TABLE` in notebook 05 recreates gold tables, which drops their row filters. The job runs this notebook last for that reason.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'retailpulse_dev';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- Tag the PII column so it can be found (and governed) by tag, not by remembering column names
ALTER TABLE silver.sales_events ALTER COLUMN loyalty_phone SET TAGS ('pii' = 'phone_number');

-- COMMAND ----------

-- Column mask: members of pii_readers see the number; everyone else sees only the last 4 digits
CREATE OR REPLACE FUNCTION ops.mask_phone_number(phone_number STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('pii_readers') THEN phone_number
    WHEN phone_number IS NULL THEN NULL
    ELSE concat('**********', right(phone_number, 4))
END;

ALTER TABLE silver.sales_events ALTER COLUMN loyalty_phone SET MASK ops.mask_phone_number;

-- COMMAND ----------

-- Row filter: a mapping table says which user may see which region
CREATE TABLE IF NOT EXISTS ops.region_access (
    user_email STRING,
    region STRING
);

-- Give yourself one region so you can see the filter work (change 'south' and re-run to see different rows)
MERGE INTO ops.region_access AS target
USING (SELECT current_user() AS user_email, 'south' AS region) AS source
ON target.user_email = source.user_email
WHEN MATCHED THEN UPDATE SET region = source.region
WHEN NOT MATCHED THEN INSERT *;

-- Admins see every region; other users only the regions mapped to them
CREATE OR REPLACE FUNCTION ops.filter_by_region(row_region STRING)
RETURNS BOOLEAN
RETURN is_account_group_member('retailpulse_admins')
    OR EXISTS (
        SELECT 1
        FROM ops.region_access
        WHERE region_access.user_email = current_user()
          AND region_access.region = row_region
    );

ALTER TABLE gold.daily_store_sales SET ROW FILTER ops.filter_by_region ON (region);

-- COMMAND ----------

-- See the effect: you should only get South stores now, and masked phone numbers
SELECT region, COUNT(*) AS store_day_rows, SUM(revenue) AS revenue
FROM gold.daily_store_sales
GROUP BY region;

-- COMMAND ----------

SELECT sale_event_id, loyalty_phone
FROM silver.sales_events
WHERE loyalty_phone IS NOT NULL
LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Grants (least privilege)
-- MAGIC Free Edition has one user, so these are the statements you'd run in a team. Groups are created in Settings → Identity and access.
-- MAGIC ```sql
-- MAGIC GRANT USE CATALOG ON CATALOG retailpulse_prod TO `analysts`;
-- MAGIC GRANT USE SCHEMA, SELECT ON SCHEMA retailpulse_prod.gold TO `analysts`;      -- gold only, no PII
-- MAGIC GRANT USE SCHEMA, SELECT ON SCHEMA retailpulse_prod.silver TO `data_engineers`;
-- MAGIC GRANT ALL PRIVILEGES ON CATALOG retailpulse_prod TO `retailpulse_admins`;
-- MAGIC -- the deploy pipeline's service principal owns the tables; humans don't write to prod by hand
-- MAGIC ```

-- COMMAND ----------

-- Lineage: Unity Catalog records which tables feed which, automatically (needs system tables enabled)
SELECT source_table_full_name, target_table_full_name, MAX(event_time) AS last_seen
FROM system.access.table_lineage
WHERE target_table_catalog = :catalog
GROUP BY source_table_full_name, target_table_full_name
ORDER BY target_table_full_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Checkpoint questions
-- MAGIC 1. Why keep `loyalty_phone` out of gold entirely instead of just masking it there?
-- MAGIC 2. Mask vs row filter vs a view: what does each one protect, and which can't be bypassed by querying the base table?
-- MAGIC 3. Bronze also holds the raw phone numbers. Who should have access to bronze in prod?
-- MAGIC 4. A user asks to be deleted (right to be forgotten). Which tables do you touch, and what about Delta time travel?
