# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Data contracts and monitoring
# MAGIC **Simple picture:** a data contract is a promise printed on the box: "always these columns, never empty, delivered by 6 AM". This notebook opens the box every run and checks the promise. Broken promise = red alert **before** the business sees wrong numbers.
# MAGIC
# MAGIC **Interview words:** data contracts, schema / nullability / uniqueness / quality rules, freshness and volume monitors, severity (critical stops the pipeline, warning only records), data observability.
# MAGIC
# MAGIC Contracts live in `contracts/*.yml`, are reviewed in PRs like code, and every result is stored in `ops.data_quality_results`.

# COMMAND ----------

dbutils.widgets.dropdown("environment", "dev", ["dev", "sit", "preprod", "prod"])
environment = dbutils.widgets.get("environment")

# COMMAND ----------

import glob
import os
import sys
from dataclasses import asdict
from datetime import datetime, timezone

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
repository_root = "/Workspace" + notebook_path.rsplit("/notebooks/", 1)[0]
sys.path.append(os.path.join(repository_root, "src"))

from pyspark.sql import functions as F

from retailpulse.config import config_for
from retailpulse.contracts import (
    check_columns,
    check_freshness,
    check_quality_rules,
    check_schema,
    check_volume,
    has_critical_failure,
    load_contract,
)

project_config = config_for(environment)

# COMMAND ----------

# Run every check in every contract against the real table
all_results = []
now = datetime.now(timezone.utc).replace(tzinfo=None)

for contract_path in sorted(glob.glob(os.path.join(repository_root, "contracts", "*.yml"))):
    contract = load_contract(contract_path)
    dataset_df = spark.table(f"{project_config.catalog}.{contract['dataset']}")

    all_results += check_schema(dataset_df, contract)
    all_results += check_columns(dataset_df, contract)
    all_results += check_quality_rules(dataset_df, contract)

    # Freshness: newest value of the contracted timestamp column
    if contract.get("freshness"):
        latest_timestamp = dataset_df.agg(F.max(contract["freshness"]["column"])).first()[0]
        all_results += check_freshness(latest_timestamp, now, contract)

    # Volume: rows ingested in the last 24h vs each of the previous 7 days
    if contract.get("volume"):
        daily_counts = (
            dataset_df
            .withColumn("days_ago", F.datediff(F.current_date(), F.to_date("_ingested_at")))
            .filter("days_ago BETWEEN 0 AND 7")
            .groupBy("days_ago").count()
            .collect()
        )
        count_by_days_ago = {row.days_ago: row["count"] for row in daily_counts}
        previous_week = [count_by_days_ago.get(days_ago, 0) for days_ago in range(1, 8) if days_ago in count_by_days_ago]
        all_results += check_volume(count_by_days_ago.get(0, 0), previous_week, contract)

# COMMAND ----------

# Store every result so trends are visible over time
run_id = now.strftime("%Y%m%dT%H%M%S")
results_df = (
    spark.createDataFrame([asdict(result) for result in all_results])
    .withColumn("run_id", F.lit(run_id))
    .withColumn("checked_at", F.current_timestamp())
)
results_df.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{project_config.ops_schema}.data_quality_results")
display(results_df.orderBy("passed", "severity", "dataset", "check_name"))

# COMMAND ----------

# Critical failures stop the job, so gold consumers are never served data that broke its contract
failed_checks = [result for result in all_results if not result.passed]
for failed_check in failed_checks:
    print(f"[{failed_check.severity.upper()}] {failed_check.dataset} {failed_check.check_name}: {failed_check.observed}")

if has_critical_failure(all_results):
    raise Exception(f"Data contract violated: {sum(1 for result in failed_checks if result.severity == 'critical')} critical check(s) failed")
print(f"{len(all_results)} checks, {len(failed_checks)} failed, none critical")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint questions
# MAGIC 1. Why is an **extra** column allowed by the schema check, but a **changed type** is not?
# MAGIC 2. Volume is a warning, freshness is critical. Argue the opposite for one of them.
# MAGIC 3. Where should this check run: after silver (before gold is built) or after gold? What does each choice protect?
# MAGIC 4. Who should be allowed to change `contracts/silver_sales_events.yml`, and why does that belong in a PR?
