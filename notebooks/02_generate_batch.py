# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Generate one batch of raw data
# MAGIC **What this does:** pretends to be the source systems (POS tills, supplier portal, product master) and drops one batch of JSON files in the landing volume.
# MAGIC
# MAGIC Run it several times. From batch 4 a new column `promo_code` appears in sales events: that is schema drift, and notebook 03 has to survive it.

# COMMAND ----------

dbutils.widgets.dropdown("environment", "dev", ["dev", "sit", "preprod", "prod"])
environment = dbutils.widgets.get("environment")

# COMMAND ----------

import os
import sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
repository_root = "/Workspace" + notebook_path.rsplit("/notebooks/", 1)[0]
sys.path.append(os.path.join(repository_root, "src"))

from retailpulse.config import ENTITIES, config_for
from retailpulse.generator import RetailDataGenerator, batch_file_name, generate_batch, to_json_lines, utc_now

project_config = config_for(environment)

# COMMAND ----------

# Work out which batch this is from the files already landed
for entity in ENTITIES:
    os.makedirs(project_config.landing_folder(entity), exist_ok=True)

existing_sales_files = os.listdir(project_config.landing_folder("sales_events"))
batch_number = len(existing_sales_files) + 1
batch_time = utc_now()
print(f"Generating batch {batch_number} at {batch_time}")

# COMMAND ----------

# Replay earlier batches in memory so prices evolve identically every run (same seed = same history)
generator = RetailDataGenerator(seed=42)
for earlier_batch_number in range(1, batch_number):
    generate_batch(generator, batch_time, earlier_batch_number)

batch_rows_by_entity = generate_batch(generator, batch_time, batch_number)

# COMMAND ----------

# Write one JSON-lines file per entity into the landing volume
for entity, rows in batch_rows_by_entity.items():
    file_path = os.path.join(project_config.landing_folder(entity), batch_file_name(entity, batch_time))
    with open(file_path, "w") as output_file:
        output_file.write(to_json_lines(rows))
    print(f"{entity:18s} {len(rows):6d} rows -> {file_path}")
