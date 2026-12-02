# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Real-time windows: revenue per store every 5 minutes
# MAGIC **Simple picture:** a window is a 5-minute bucket. Every sale drops into the bucket for the time it *happened* (event time), not the time it *arrived*. The watermark is the rule "I'll keep a bucket open for latecomers for 3 hours, then seal it".
# MAGIC
# MAGIC **Interview words:** event time vs processing time, tumbling / sliding / session windows, watermarks, output modes (append / update / complete), state store, late data.
# MAGIC
# MAGIC Locally, `local/streaming/windowed_sales_stream.py` does the same thing straight from Kafka.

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
from retailpulse.transforms import windowed_store_sales

project_config = config_for(environment)

# COMMAND ----------

# Stream from silver (already clean and deduplicated) and bucket sales into 5-minute windows
sales_stream = spark.readStream.table(f"{project_config.silver_schema}.sales_events")
store_windows = windowed_store_sales(sales_stream, "5 minutes", "3 hours")

# Append mode writes a window only once the watermark has passed it, so each row is final and never rewritten
(store_windows.writeStream
    .outputMode("append")
    .option("checkpointLocation", project_config.checkpoint_folder("gold_sales_5min_by_store"))
    .trigger(availableNow=True)
    .toTable(f"{project_config.gold_schema}.sales_5min_by_store")
    .awaitTermination())

# COMMAND ----------

display(spark.table(f"{project_config.gold_schema}.sales_5min_by_store").orderBy(F.desc("window_start"), "store_id").limit(50))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Try this
# MAGIC 1. Change the window to a **sliding** window: `F.window("event_time", "10 minutes", "5 minutes")`. How many windows does one sale now belong to?
# MAGIC 2. Run notebook 02 → 03 → 04 → 07 again. Why do the newest windows **not** appear yet in append mode?
# MAGIC
# MAGIC ### Checkpoint questions
# MAGIC 1. A sale happened at 10:02 and arrives at 13:30. Watermark is 3 hours. Is it counted? What if it arrives at 13:01?
# MAGIC 2. Why does a stateful stream **without** a watermark eventually run out of memory?
# MAGIC 3. Append vs update vs complete mode: which one can write to a Delta table without ever rewriting rows?
# MAGIC 4. On serverless only `availableNow` triggers exist. How is that still "streaming"? (Hint: incremental + checkpoint.)
