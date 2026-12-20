# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Bronze: ingest raw files with Auto Loader
# MAGIC **Simple picture:** Auto Loader is a security guard at the loading dock with a notebook. Every box (file) that arrives gets written in the notebook (checkpoint), so no box is ever unpacked twice, even if the guard goes home and comes back.
# MAGIC
# MAGIC **Interview words:** incremental file ingestion, exactly-once via checkpoints, schema inference + evolution, rescued data column, `availableNow` trigger (the only streaming trigger serverless supports besides `once`).
# MAGIC
# MAGIC Bronze rule: **store everything as it arrived**, plus audit columns. No cleaning here.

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

from retailpulse.config import ENTITIES, config_for

project_config = config_for(environment)

# COMMAND ----------

# One Auto Loader stream per entity: read new JSON files, add audit columns, append to a bronze table
def ingest_entity_to_bronze(entity: str):
    bronze_table_name = f"{project_config.bronze_schema}.{entity}"
    raw_stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", project_config.checkpoint_folder(f"{entity}_schema"))
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(project_config.landing_folder(entity))
    )
    bronze_stream = (
        raw_stream
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    return (
        bronze_stream.writeStream
        .option("checkpointLocation", project_config.checkpoint_folder(f"bronze_{entity}"))
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(bronze_table_name)
    )

# COMMAND ----------

# Run every entity; when a new column appears the stream stops once by design, so we retry one time
for entity in ENTITIES:
    if not os.path.exists(project_config.landing_folder(entity)) or not os.listdir(project_config.landing_folder(entity)):
        print(f"skip {entity}: no files yet")
        continue
    try:
        ingest_entity_to_bronze(entity).awaitTermination()
    except Exception as stream_error:
        if "UNKNOWN_FIELD_EXCEPTION" in str(stream_error) or "NewColumn" in str(stream_error):
            print(f"{entity}: schema changed, restarting stream with the new schema")
            ingest_entity_to_bronze(entity).awaitTermination()
        else:
            raise
    print(f"{entity}: bronze rows = {spark.table(f'{project_config.bronze_schema}.{entity}').count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint questions (answer out loud before moving on)
# MAGIC 1. Run this notebook twice without new files. Why does the row count not change?
# MAGIC 2. Where is the inferred schema stored, and what happens when `promo_code` shows up?
# MAGIC 3. What is `_rescued_data` and when would it be non-null?
# MAGIC 4. Directory listing vs file notification mode: when would you switch at 10 million files per day?
