# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Performance lab: measure, fix, measure again
# MAGIC **Simple picture:** Spark splits work across many cooks. If one store has 40% of all orders, one cook gets 40% of the work while the others wait. That's **skew**. The job is only as fast as its slowest cook.
# MAGIC
# MAGIC Every experiment here has the same shape: **baseline → fix → numbers**. Results are saved to `ops.performance_results` so you can quote real numbers in interviews.
# MAGIC
# MAGIC | # | Problem | Fix |
# MAGIC |---|---|---|
# MAGIC | 1 | Skewed aggregation | two-stage salted aggregation |
# MAGIC | 2 | Big table joined to a small one | broadcast join |
# MAGIC | 3 | Big table joined to a big table, both skewed | salting the join key (and what AQE does for you) |
# MAGIC | 4 | Thousands of tiny files | `OPTIMIZE` (compaction) |
# MAGIC | 5 | Query reads every file for one day | liquid clustering → data skipping |
# MAGIC
# MAGIC Serverless note: you can't toggle AQE or shuffle partitions on serverless (they're managed). We measure what you *can* control: query shape, join strategy, data layout.

# COMMAND ----------

dbutils.widgets.dropdown("environment", "dev", ["dev", "sit", "preprod", "prod"])
dbutils.widgets.text("row_count", "10000000")
environment = dbutils.widgets.get("environment")
row_count = int(dbutils.widgets.get("row_count"))
catalog = f"retailpulse_{environment}"
lab_schema = f"{catalog}.perf_lab"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {lab_schema}")

# COMMAND ----------

import time

from pyspark.sql import functions as F

experiment_results = []


# Run an action that forces full execution without writing data (noop sink), and time it
def time_query(experiment: str, variant: str, dataframe, note: str = ""):
    started = time.time()
    dataframe.write.format("noop").mode("overwrite").save()
    seconds = round(time.time() - started, 2)
    experiment_results.append((experiment, variant, seconds, note))
    print(f"{experiment:28s} {variant:26s} {seconds:8.2f}s  {note}")
    return seconds

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the skewed dataset (10M rows, store S001 = 40%)

# COMMAND ----------

# Generate rows inside Spark with spark.range: fast, distributed, no driver memory used
skewed_sales = (
    spark.range(row_count)
    .withColumn("random_value", F.rand(seed=7))
    .withColumn(
        "store_id",
        F.when(F.col("random_value") < 0.4, F.lit("S001"))
        .otherwise(F.format_string("S%03d", (F.floor(F.rand(seed=8) * 24) + 2).cast("int"))),
    )
    .withColumn("product_id", F.format_string("P%04d", (F.floor(F.rand(seed=9) * 200) + 1).cast("int")))
    .withColumn("quantity", (F.floor(F.rand(seed=10) * 6) + 1).cast("int"))
    .withColumn("unit_price", F.round(F.rand(seed=11) * 890 + 10, 2))
    .withColumn("sale_date", F.date_add(F.lit("2026-01-01"), (F.floor(F.rand(seed=12) * 330)).cast("int")))
    .withColumn("sales_amount", F.col("quantity") * F.col("unit_price"))
    .drop("random_value")
)
skewed_sales.write.mode("overwrite").saveAsTable(f"{lab_schema}.sales_skewed")

# Returns: 5M rows, also skewed towards S001, so a big-to-big join is skewed on both sides
(spark.table(f"{lab_schema}.sales_skewed").sample(fraction=0.5, seed=3)
    .select("store_id", "product_id", F.col("quantity").alias("returned_quantity"))
    .write.mode("overwrite").saveAsTable(f"{lab_schema}.returns_skewed"))

display(spark.sql(f"""
SELECT store_id, COUNT(*) AS row_count, ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS percent_of_rows
FROM {lab_schema}.sales_skewed GROUP BY store_id ORDER BY row_count DESC LIMIT 5
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Experiment 1: skewed aggregation → salting
# MAGIC Aggregating distinct products per store sends **all S001 rows to one task**.
# MAGIC Salting adds a random number 0–15 to the key, so S001 is split across 16 tasks; then a second, tiny aggregation combines the 16 partial results.

# COMMAND ----------

sales = spark.table(f"{lab_schema}.sales_skewed")

# Baseline: one shuffle on store_id, the S001 task does 40% of all the work
baseline_aggregation = sales.groupBy("store_id", "product_id").agg(F.sum("sales_amount").alias("revenue"))
time_query("1_skewed_aggregation", "baseline", baseline_aggregation)

# Fix: stage 1 aggregates on (store, product, salt), stage 2 removes the salt
salt_buckets = 16
salted_aggregation = (
    sales.withColumn("salt", (F.rand(seed=1) * salt_buckets).cast("int"))
    .groupBy("store_id", "product_id", "salt").agg(F.sum("sales_amount").alias("partial_revenue"))
    .groupBy("store_id", "product_id").agg(F.sum("partial_revenue").alias("revenue"))
)
time_query("1_skewed_aggregation", "salted_16", salted_aggregation, "two-stage")

# COMMAND ----------

# MAGIC %md
# MAGIC **Look at the Spark UI** (click "See performance" under the cell → Spark UI → Stages): in the baseline, compare the **max** task duration to the **median**. That gap is skew.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Experiment 2: big-to-small join → broadcast
# MAGIC A sort-merge join shuffles **both** sides by the key. A broadcast join copies the small table to every executor, so the 10M-row side never moves.

# COMMAND ----------

store_targets = spark.createDataFrame(
    [(f"S{store_number:03d}", float(store_number * 100000)) for store_number in range(1, 26)],
    ["store_id", "monthly_target"],
)

# Baseline: force a shuffle join with a hint so we can see the cost
shuffle_join = sales.join(store_targets.hint("SHUFFLE_MERGE"), "store_id")
time_query("2_big_to_small_join", "shuffle_merge", shuffle_join)

# Fix: broadcast the 25-row table
broadcast_join = sales.join(F.broadcast(store_targets), "store_id")
time_query("2_big_to_small_join", "broadcast", broadcast_join)

broadcast_join.explain()  # look for BroadcastHashJoin and no Exchange on the sales side

# COMMAND ----------

# MAGIC %md
# MAGIC ## Experiment 3: big-to-big skewed join → salted join
# MAGIC Both sides are big, so broadcast is not an option. Salting the join: add salt 0–N to the big side, and **replicate** the other side N times (one copy per salt value).
# MAGIC
# MAGIC On Databricks, **AQE skew-join handling** often does this automatically (it splits oversized partitions at runtime). Know both: the manual technique is what you use on Beam, Flink, or older Spark.

# COMMAND ----------

returns_by_store_product = (
    spark.table(f"{lab_schema}.returns_skewed")
    .groupBy("store_id", "product_id").agg(F.sum("returned_quantity").alias("returned_quantity"))
)
sales_by_store_product_day = sales.groupBy("store_id", "product_id", "sale_date").agg(F.sum("quantity").alias("sold_quantity"))

# Baseline: plain join, AQE decides
plain_join = sales_by_store_product_day.join(returns_by_store_product, ["store_id", "product_id"])
time_query("3_big_to_big_join", "plain_with_aqe", plain_join)

# Fix: salt the big side, replicate the other side once per salt value
join_salt_buckets = 8
salted_left = sales_by_store_product_day.withColumn("salt", (F.rand(seed=2) * join_salt_buckets).cast("int"))
replicated_right = returns_by_store_product.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(join_salt_buckets - 1))))
salted_join = salted_left.join(replicated_right, ["store_id", "product_id", "salt"]).drop("salt")
time_query("3_big_to_big_join", "salted_8", salted_join, "right side x8")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Experiment 4: small files → OPTIMIZE
# MAGIC Every file costs a cloud-storage request plus metadata work. 2,000 files of 50 KB is far slower to read than 4 files of 25 MB holding the same rows.

# COMMAND ----------

small_files_table = f"{lab_schema}.sales_small_files"
sales.repartition(2000).write.mode("overwrite").saveAsTable(small_files_table)
files_before = spark.sql(f"DESCRIBE DETAIL {small_files_table}").first()["numFiles"]

# Same query before and after compaction: one store, counted per day
def day_filter_query(table_name):
    return spark.table(table_name).filter(F.col("store_id") == "S007").groupBy("sale_date").count()


time_query("4_small_files", "before_optimize", day_filter_query(small_files_table), f"{files_before} files")

spark.sql(f"OPTIMIZE {small_files_table}")
files_after = spark.sql(f"DESCRIBE DETAIL {small_files_table}").first()["numFiles"]
time_query("4_small_files", "after_optimize", day_filter_query(small_files_table), f"{files_after} files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Experiment 5: liquid clustering → data skipping
# MAGIC Delta stores min/max values per file. If rows are **clustered** by `sale_date`, a query for one day can skip almost every file. Unclustered, each file contains every date, so nothing can be skipped.

# COMMAND ----------

clustered_table = f"{lab_schema}.sales_clustered"
spark.sql(f"CREATE OR REPLACE TABLE {clustered_table} CLUSTER BY (sale_date) AS SELECT * FROM {lab_schema}.sales_skewed")
spark.sql(f"OPTIMIZE {clustered_table}")

# Same query on both layouts: revenue for a single day
def one_day_query(table_name):
    return spark.table(table_name).filter(F.col("sale_date") == "2026-06-15").agg(F.sum("sales_amount"))


time_query("5_data_skipping", "unclustered", one_day_query(f"{lab_schema}.sales_skewed"))
time_query("5_data_skipping", "clustered_by_sale_date", one_day_query(clustered_table))

# COMMAND ----------

# MAGIC %md
# MAGIC To see **files pruned**, run the same query in the SQL editor and open **Query profile** → the scan node shows "files read" vs "files pruned".

# COMMAND ----------

# Save the numbers so they can be compared across runs and quoted in interviews
(spark.createDataFrame(experiment_results, ["experiment", "variant", "seconds", "note"])
    .withColumn("row_count", F.lit(row_count))
    .withColumn("measured_at", F.current_timestamp())
    .write.mode("append").saveAsTable(f"{catalog}.ops.performance_results"))

display(spark.table(f"{catalog}.ops.performance_results").orderBy(F.desc("measured_at"), "experiment", "variant"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint questions
# MAGIC 1. In experiment 1, why does salting need **two** aggregations?
# MAGIC 2. When is a broadcast join a **bad** idea? (Hint: the driver collects the small side first.)
# MAGIC 3. In experiment 3, why do we replicate the right side instead of salting it randomly too?
# MAGIC 4. Partitioning by `sale_date` vs clustering by `sale_date`: what goes wrong with partitioning by `store_id, product_id`?
# MAGIC 5. Your salted version was **slower** on 10M rows. Why can that happen, and at what size would it win? (Answer honestly from your numbers.)
