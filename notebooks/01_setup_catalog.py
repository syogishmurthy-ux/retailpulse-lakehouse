# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Set up the catalog
# MAGIC **What this does:** creates one catalog per environment, the medallion schemas, and the volume where raw files land.
# MAGIC
# MAGIC **Simple picture:** a catalog is a building, a schema is a floor, a table is a room, and a volume is the loading dock where trucks drop boxes (files).

# COMMAND ----------

dbutils.widgets.dropdown("environment", "dev", ["dev", "sit", "preprod", "prod"])
environment = dbutils.widgets.get("environment")

# COMMAND ----------

# Make the src/ folder importable (serverless has no guaranteed working directory)
import os
import sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
repository_root = "/Workspace" + notebook_path.rsplit("/notebooks/", 1)[0]
sys.path.append(os.path.join(repository_root, "src"))

from retailpulse.config import config_for

project_config = config_for(environment)
print(project_config)

# COMMAND ----------

# Create the catalog; on Free Edition this works because you are the metastore admin
spark.sql(f"CREATE CATALOG IF NOT EXISTS {project_config.catalog}")

# COMMAND ----------

# One schema per layer, ops for quarantine, pipeline for the Lakeflow version
for schema_name in ["landing", "bronze", "silver", "gold", "ops", "pipeline"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {project_config.catalog}.{schema_name}")

# COMMAND ----------

# The managed volume is the landing zone for raw JSON files and stream checkpoints
spark.sql(f"CREATE VOLUME IF NOT EXISTS {project_config.landing_schema}.raw")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {project_config.landing_schema}.checkpoints")

display(spark.sql(f"SHOW SCHEMAS IN {project_config.catalog}"))
