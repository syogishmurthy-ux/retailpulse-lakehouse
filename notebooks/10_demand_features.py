# Databricks notebook source
# MAGIC %md
# MAGIC # 10 · Demand features for forecasting
# MAGIC **Simple picture:** to guess tomorrow's sales, look at yesterday, the same day last week, and the average of the last 7 days. Those "clues" are **features**. A feature table keeps them ready so data scientists never rebuild them.
# MAGIC
# MAGIC **Interview words:** feature engineering, point-in-time correctness (no leakage), feature tables with primary keys, training/serving skew, baseline model, MAPE.
# MAGIC
# MAGIC The DE's job: correct, fresh, documented features. The data scientist's job: the model. We still build a **baseline** so there's a number to beat.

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
from retailpulse.transforms import build_demand_features

project_config = config_for(environment)
gold = project_config.gold_schema

# COMMAND ----------

# Units sold per store x product x day, with the average price paid and whether any promo was used
daily_units = (
    spark.table(f"{gold}.fact_sales")
    .withColumn("sale_date", F.to_date(F.col("sale_date_key").cast("string"), "yyyyMMdd"))
    .groupBy("store_id", "product_id", "sale_date")
    .agg(
        F.sum("quantity").alias("units_sold"),
        F.round(F.avg("unit_price"), 2).alias("average_unit_price"),
        F.max(F.col("promo_code").isNotNull()).alias("had_promotion"),
    )
)

# Lags and rolling averages look only at earlier days, so training never sees the answer
demand_features = build_demand_features(daily_units)

# COMMAND ----------

# Save as a feature table: a Delta table with a primary key (store, product, day) that Unity Catalog can serve
feature_table = f"{gold}.demand_features"
demand_features.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(feature_table)
for key_column in ["store_id", "product_id", "sale_date"]:
    spark.sql(f"ALTER TABLE {feature_table} ALTER COLUMN {key_column} SET NOT NULL")
spark.sql(f"ALTER TABLE {feature_table} DROP CONSTRAINT IF EXISTS demand_features_pk")
spark.sql(f"ALTER TABLE {feature_table} ADD CONSTRAINT demand_features_pk PRIMARY KEY (store_id, product_id, sale_date)")
spark.sql(f"COMMENT ON TABLE {feature_table} IS 'Daily demand features per store x product. Point-in-time safe: every feature uses only earlier days.'")

# COMMAND ----------

# Baseline forecast: predict today = average of the previous 7 days. Error measured as MAPE.
baseline_error = (
    spark.table(feature_table)
    .filter("average_units_previous_seven_days IS NOT NULL AND units_sold > 0")
    .withColumn("absolute_percentage_error", F.abs(F.col("units_sold") - F.col("average_units_previous_seven_days")) / F.col("units_sold"))
    .agg(F.round(100 * F.avg("absolute_percentage_error"), 1).alias("baseline_mape_percent"), F.count("*").alias("rows_scored"))
)
display(baseline_error)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint questions
# MAGIC 1. Why does the 7-day average use `rowsBetween(-7, -1)` and not `(-6, 0)`? What is leakage?
# MAGIC 2. `lag(7)` counts rows, not days. What goes wrong when a product sells nothing on some days, and how would you fix it? (Hint: a store × product × calendar spine.)
# MAGIC 3. Training uses this table; a live forecast service needs the same features at request time. What is training/serving skew?
# MAGIC 4. The baseline MAPE is your target to beat. What would you tell a data scientist whose model scores worse?
