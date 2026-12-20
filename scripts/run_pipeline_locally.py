"""
Run the real silver, contract and gold notebooks end to end on local Spark with Delta Lake, then check the results.

    pip install -r requirements-dev.txt -r requirements-integration.txt
    python scripts/run_pipeline_locally.py

Databricks-only parts are replaced: Auto Loader becomes a plain JSON read, Unity Catalog becomes the local catalog.
"""

import glob
import json
import os
import shutil
import sys
import tempfile
from datetime import timedelta
from types import SimpleNamespace

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

REPOSITORY_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPOSITORY_ROOT, "src"))

from retailpulse import config  # noqa: E402
from retailpulse.generator import RetailDataGenerator, batch_file_name, generate_batch, to_json_lines, utc_now  # noqa: E402

BATCH_COUNT = 5
work_folder = tempfile.mkdtemp(prefix="retailpulse_")


# Same table names as Databricks, but in the local catalog and a temporary folder
class LocalConfig(config.ProjectConfig):
    landing_path = property(lambda self: os.path.join(work_folder, "landing"))
    checkpoint_path = property(lambda self: os.path.join(work_folder, "checkpoints"))


project_config = LocalConfig(catalog="spark_catalog")
config.config_for = lambda environment: project_config

# Google's mirror of Maven Central is a fallback, because Central sometimes refuses shared CI runners
spark = configure_spark_with_delta_pip(
    SparkSession.builder.master("local[2]")
    .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2/")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.sources.default", "delta")
    .config("spark.sql.warehouse.dir", os.path.join(work_folder, "warehouse"))
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


# Execute a Python notebook as it is, with stand-ins for the objects Databricks injects
def run_python_notebook(file_name: str):
    notebook_path = os.path.join(REPOSITORY_ROOT, "notebooks", file_name)
    context = SimpleNamespace(notebookPath=lambda: SimpleNamespace(get=lambda: notebook_path))
    notebook = SimpleNamespace(getContext=lambda: context)
    entry_point = SimpleNamespace(getDbutils=lambda: SimpleNamespace(notebook=lambda: notebook))
    dbutils = SimpleNamespace(
        widgets=SimpleNamespace(dropdown=lambda *arguments: None, get=lambda name: "dev"),
        notebook=SimpleNamespace(entry_point=entry_point),
    )
    with open(notebook_path) as notebook_file:
        source_code = notebook_file.read().replace('"/Workspace" + ', "")
    exec(compile(source_code, file_name, "exec"), {"spark": spark, "dbutils": dbutils, "display": lambda frame: frame.show(50, False)})


# Execute a SQL notebook statement by statement; widgets and USE CATALOG only exist on Databricks
def run_sql_notebook(file_name: str):
    with open(os.path.join(REPOSITORY_ROOT, "notebooks", file_name)) as notebook_file:
        code_lines = [line for line in notebook_file if not line.startswith("--")]
    for statement in "".join(code_lines).split(";"):
        if statement.strip() and not statement.strip().startswith(("CREATE WIDGET", "USE CATALOG")):
            spark.sql(statement)


# Land one batch as JSON files, then append those files to bronze (stands in for Auto Loader)
def land_and_load(batch_rows: dict, batch_time):
    for entity, rows in batch_rows.items():
        folder = project_config.landing_folder(entity)
        os.makedirs(folder, exist_ok=True)
        file_path = os.path.join(folder, batch_file_name(entity, batch_time))
        with open(file_path, "w") as output_file:
            output_file.write(to_json_lines(rows))
        load_file(entity, file_path)


def load_file(entity: str, file_path: str):
    (spark.read.json(file_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(file_path))
        .write.mode("append").option("mergeSchema", "true").saveAsTable(f"{project_config.bronze_schema}.{entity}"))


def one_value(query: str):
    return spark.sql(query).first()[0]


checks = []


def check(description: str, actual, expected):
    checks.append(actual == expected)
    print(f"{'PASS' if actual == expected else 'FAIL'}  {description}: {actual} (expected {expected})")


for schema_name in ["bronze", "silver", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")

# Five daily batches, with silver run after each one, the way the job runs
generator = RetailDataGenerator(seed=42)
first_batch_time = utc_now() - timedelta(days=BATCH_COUNT - 1)
for batch_number in range(1, BATCH_COUNT + 1):
    batch_time = first_batch_time + timedelta(days=batch_number - 1)
    land_and_load(generate_batch(generator, batch_time, batch_number), batch_time)
    run_python_notebook("04_silver.py")
run_python_notebook("08_data_monitoring.py")
run_sql_notebook("05_gold.sql")

# Expected answers are worked out from the raw files in plain Python, not with the pipeline's own code
raw_sales, raw_shipments = [], []
for entity, rows in [("sales_events", raw_sales), ("shipment_updates", raw_shipments)]:
    for file_path in sorted(glob.glob(os.path.join(project_config.landing_folder(entity), "*.json"))):
        with open(file_path) as input_file:
            rows += [json.loads(line) for line in input_file]
valid_sales = {row["sale_event_id"]: row for row in raw_sales if row["store_id"] and row["quantity"] > 0}
newest_status = {}
for row in raw_shipments:
    if row["shipment_id"] not in newest_status or row["status_time"] > newest_status[row["shipment_id"]]["status_time"]:
        newest_status[row["shipment_id"]] = row
expected_revenue = sum(round(row["quantity"] * round(row["unit_price"] * 100)) for row in valid_sales.values())

check("raw sales rows read", one_value("SELECT COUNT(*) FROM bronze.sales_events"), len(raw_sales))
check("silver sales, deduplicated and valid", one_value("SELECT COUNT(*) FROM silver.sales_events"), len(valid_sales))
check("quarantined rows", one_value("SELECT COUNT(*) FROM ops.quarantine_sales_events"),
      sum(1 for row in raw_sales if not row["store_id"] or row["quantity"] <= 0))
shipment_status = {row.shipment_id: row.status for row in spark.table("silver.shipments_current").collect()}
current_prices = {row.product_id: float(row.unit_price) for row in spark.table("silver.product_history").filter("is_current").collect()}
check("silver shipments keep the newest status", shipment_status == {key: row["status"] for key, row in newest_status.items()}, True)
check("current product prices match the source", current_prices == generator.current_product_prices, True)
check("gold fact rows", one_value("SELECT COUNT(*) FROM gold.fact_sales"), len(valid_sales))
check("gold revenue in paise", int(one_value("SELECT SUM(sales_amount) FROM gold.fact_sales") * 100), expected_revenue)
check("sales without a product version", one_value("SELECT COUNT(*) FROM gold.fact_sales WHERE product_version_key IS NULL"), 0)

# Replay a whole sales file: revenue must not move
replayed_file = sorted(glob.glob(os.path.join(project_config.landing_folder("sales_events"), "*.json")))[1]
load_file("sales_events", replayed_file)
run_python_notebook("04_silver.py")
run_sql_notebook("05_gold.sql")
check("gold revenue after replaying a file", int(one_value("SELECT SUM(sales_amount) FROM gold.fact_sales") * 100), expected_revenue)

spark.stop()
shutil.rmtree(work_folder, ignore_errors=True)
print(f"{sum(checks)} of {len(checks)} checks passed")
sys.exit(0 if all(checks) else 1)
