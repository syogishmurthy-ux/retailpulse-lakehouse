# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Silver: clean, deduplicate, apply CDC
# MAGIC **Simple picture:** bronze is the pile of boxes as they came off the truck. Silver is the shelf: every item checked, duplicates thrown out, broken items put in a "returns" bin (quarantine) with a note saying what was wrong.
# MAGIC
# MAGIC Three patterns every product company asks about:
# MAGIC | Table | Pattern | Why |
# MAGIC |---|---|---|
# MAGIC | `silver.sales_events` | insert-only MERGE on `sale_event_id` | idempotent: replays and POS retries never double count revenue |
# MAGIC | `silver.shipments_current` | SCD Type 1 MERGE with "only newer wins" | out-of-order status updates must not move a shipment backwards |
# MAGIC | `silver.product_history` | SCD Type 2 MERGE | facts must join to the price that was true **at the time of sale** |

# COMMAND ----------

dbutils.widgets.dropdown("environment", "dev", ["dev", "sit", "preprod", "prod"])
environment = dbutils.widgets.get("environment")

# COMMAND ----------

import os
import sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
repository_root = "/Workspace" + notebook_path.rsplit("/notebooks/", 1)[0]
sys.path.append(os.path.join(repository_root, "src"))

from pyspark.sql import functions as F

from retailpulse.config import config_for
from retailpulse.transforms import (
    SALES_QUALITY_RULES,
    build_shipment_current_state,
    keep_latest_per_key,
    split_valid_and_quarantined,
    standardise_sales_events,
)

project_config = config_for(environment)
silver = project_config.silver_schema
bronze = project_config.bronze_schema
ops = project_config.ops_schema

# COMMAND ----------

# Create silver targets up front with explicit schemas and liquid clustering on the common filter keys
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver}.sales_events (
  sale_event_id STRING, store_id STRING, product_id STRING, quantity INT,
  unit_price DECIMAL(10,2), sales_amount DECIMAL(12,2), event_time TIMESTAMP, sale_date DATE,
  payment_type STRING, promo_code STRING, loyalty_phone STRING, _ingested_at TIMESTAMP
) CLUSTER BY (sale_date, store_id)
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {ops}.quarantine_sales_events (
  sale_event_id STRING, store_id STRING, product_id STRING, quantity INT, unit_price DECIMAL(10,2),
  event_time TIMESTAMP, failed_rules ARRAY<STRING>, _source_file STRING, quarantined_at TIMESTAMP
)
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver}.shipments_current (
  shipment_id STRING, supplier_id STRING, store_id STRING, product_id STRING, quantity INT,
  status STRING, status_time TIMESTAMP, shipped_at TIMESTAMP, expected_at TIMESTAMP, delivered_at TIMESTAMP,
  is_delivered BOOLEAN, is_on_time BOOLEAN, delay_hours DOUBLE
) CLUSTER BY (supplier_id)
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver}.product_history (
  product_id STRING, product_name STRING, category STRING, supplier_id STRING, unit_price DECIMAL(10,2),
  sequence_number BIGINT, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN
) CLUSTER BY (product_id)
""")

# COMMAND ----------

# Sales: standardise, quarantine bad rows, insert only events we have never seen
# WITH SCHEMA EVOLUTION lets a new source column (loyalty_phone) be added to an existing table safely
def upsert_sales_batch(batch_df, batch_id):
    batch_spark = batch_df.sparkSession
    # Columns that older batches don't have yet arrive as nulls
    for optional_column in ["promo_code", "loyalty_phone"]:
        if optional_column not in batch_df.columns:
            batch_df = batch_df.withColumn(optional_column, F.lit(None).cast("string"))
    valid_df, quarantined_df = split_valid_and_quarantined(standardise_sales_events(batch_df), SALES_QUALITY_RULES)

    (quarantined_df
        .select("sale_event_id", "store_id", "product_id", "quantity", "unit_price", "event_time", "failed_rules", "_source_file")
        .withColumn("quarantined_at", F.current_timestamp())
        .write.mode("append").saveAsTable(f"{ops}.quarantine_sales_events"))

    (valid_df
        .dropDuplicates(["sale_event_id"])
        .select("sale_event_id", "store_id", "product_id", "quantity", "unit_price", "sales_amount",
                "event_time", "sale_date", "payment_type", "promo_code", "loyalty_phone", "_ingested_at")
        .createOrReplaceTempView("incoming_sales_events"))

    batch_spark.sql(f"""
        MERGE WITH SCHEMA EVOLUTION INTO {silver}.sales_events AS target
        USING incoming_sales_events AS incoming
        ON target.sale_event_id = incoming.sale_event_id
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# Shipments: keep the newest status per shipment, and never let an older update overwrite a newer one
def upsert_shipments_batch(batch_df, batch_id):
    batch_spark = batch_df.sparkSession
    (build_shipment_current_state(batch_df)
        .select("shipment_id", "supplier_id", "store_id", "product_id", F.col("quantity").cast("int").alias("quantity"),
                "status", "status_time", "shipped_at", "expected_at", "delivered_at",
                "is_delivered", "is_on_time", "delay_hours")
        .createOrReplaceTempView("incoming_shipments"))

    batch_spark.sql(f"""
        MERGE INTO {silver}.shipments_current AS target
        USING incoming_shipments AS incoming
        ON target.shipment_id = incoming.shipment_id
        WHEN MATCHED AND incoming.status_time > target.status_time THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# Products: SCD Type 2 with the "staged union" MERGE trick
# Each changed product appears twice in the source: once to close the old row (merge_key = product_id),
# once with merge_key = NULL so it never matches and is inserted as the new current row.
def upsert_product_history_batch(batch_df, batch_id):
    batch_spark = batch_df.sparkSession
    latest_change_per_product = keep_latest_per_key(
        batch_df.dropDuplicates(["product_id", "sequence_number"]), ["product_id"], "sequence_number"
    ).withColumn("changed_at", F.to_timestamp("changed_at"))
    latest_change_per_product.createOrReplaceTempView("incoming_product_changes")

    batch_spark.sql(f"""
        MERGE INTO {silver}.product_history AS target
        USING (
            SELECT
                incoming.product_id AS merge_key,
                incoming.*
            FROM incoming_product_changes AS incoming

            UNION ALL

            SELECT
                NULL AS merge_key,
                incoming.*
            FROM incoming_product_changes AS incoming
            INNER JOIN {silver}.product_history AS current_version
                ON incoming.product_id = current_version.product_id
               AND current_version.is_current = true
               AND incoming.sequence_number > current_version.sequence_number
            WHERE incoming.operation <> 'DELETE'
        ) AS staged_changes
        ON target.product_id = staged_changes.merge_key AND target.is_current = true
        WHEN MATCHED AND staged_changes.sequence_number > target.sequence_number THEN UPDATE SET
            is_current = false,
            valid_to = staged_changes.changed_at
        WHEN NOT MATCHED AND staged_changes.operation <> 'DELETE' THEN INSERT (
            product_id, product_name, category, supplier_id, unit_price,
            sequence_number, valid_from, valid_to, is_current
        ) VALUES (
            staged_changes.product_id, staged_changes.product_name, staged_changes.category,
            staged_changes.supplier_id, CAST(staged_changes.unit_price AS DECIMAL(10,2)),
            staged_changes.sequence_number, staged_changes.changed_at, NULL, true
        )
    """)

# COMMAND ----------

# Wire each bronze table to its upsert function as an incremental stream
def run_incremental(bronze_table: str, upsert_function, checkpoint_name: str):
    (spark.readStream.table(f"{bronze}.{bronze_table}")
        .writeStream
        .foreachBatch(upsert_function)
        .option("checkpointLocation", project_config.checkpoint_folder(checkpoint_name))
        .trigger(availableNow=True)
        .start()
        .awaitTermination())

run_incremental("sales_events", upsert_sales_batch, "silver_sales_events")
run_incremental("shipment_updates", upsert_shipments_batch, "silver_shipments")
run_incremental("product_changes", upsert_product_history_batch, "silver_product_history")

# COMMAND ----------

# Small reference tables: rebuild from the latest bronze row per key
(keep_latest_per_key(spark.table(f"{bronze}.stores"), ["store_id"], "_ingested_at")
    .drop("_rescued_data", "_source_file").write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{silver}.stores"))
(keep_latest_per_key(spark.table(f"{bronze}.suppliers"), ["supplier_id"], "_ingested_at")
    .drop("_rescued_data", "_source_file").write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{silver}.suppliers"))

# COMMAND ----------

# Quick health check of the layer
display(spark.sql(f"""
SELECT 'sales_events' AS table_name, COUNT(*) AS row_count FROM {silver}.sales_events
UNION ALL SELECT 'quarantine_sales_events', COUNT(*) FROM {ops}.quarantine_sales_events
UNION ALL SELECT 'shipments_current', COUNT(*) FROM {silver}.shipments_current
UNION ALL SELECT 'product_history', COUNT(*) FROM {silver}.product_history
UNION ALL SELECT 'product_history_current', COUNT(*) FROM {silver}.product_history WHERE is_current
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint questions
# MAGIC 1. Why is the sales MERGE "insert only"? What breaks if you use plain `append`?
# MAGIC 2. In the SCD2 MERGE, why does each changed product appear twice in the source?
# MAGIC 3. This batch keeps only the latest change per product. Which history do we lose, and how would AUTO CDC in notebook 06 fix it?
# MAGIC 4. What does `foreachBatch` give you that a plain streaming write does not? What is its delivery guarantee?
