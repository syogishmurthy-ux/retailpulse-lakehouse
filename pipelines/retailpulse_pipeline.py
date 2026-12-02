"""
RetailPulse as a Lakeflow Declarative Pipeline.

Notebooks 03-05 show HOW each step works by hand (MERGE, checkpoints, SCD2).
This file says WHAT the tables should be, and Databricks works out the how:
ordering, checkpoints, retries, data quality, CDC and lineage.

Interview line: "I built it imperatively first to understand the mechanics,
then declaratively for production because it removes a class of bugs."
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

landing_path = spark.conf.get("retailpulse.landing_path")


# Bronze: one Auto Loader streaming table per entity, raw as it arrived
def define_bronze_table(entity: str):
    @dp.table(name=f"bronze_{entity}", comment=f"Raw {entity} files as they arrived")
    def bronze_table():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .load(f"{landing_path}/{entity}")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )


for entity_name in ["stores", "suppliers", "product_changes", "sales_events", "shipment_updates"]:
    define_bronze_table(entity_name)


# Silver sales: expectations replace the hand-written quarantine; bad rows are dropped and counted
@dp.table(name="silver_sales_events", comment="Clean, deduplicated sales events", cluster_by=["sale_date", "store_id"])
@dp.expect_all_or_drop({
    "store_id_present": "store_id IS NOT NULL",
    "product_id_present": "product_id IS NOT NULL",
    "quantity_positive": "quantity > 0",
    "unit_price_positive": "unit_price > 0",
})
def silver_sales_events():
    return (
        spark.readStream.table("bronze_sales_events")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withWatermark("event_time", "3 days")
        .dropDuplicatesWithinWatermark(["sale_event_id"])
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
        .withColumn("sales_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))
        .withColumn("sale_date", F.to_date("event_time"))
    )


# Silver products: AUTO CDC builds SCD Type 2 history, handles out-of-order rows and deletes
dp.create_streaming_table(name="silver_product_history", comment="Product master with full SCD2 history")

dp.create_auto_cdc_flow(
    target="silver_product_history",
    source="bronze_product_changes",
    keys=["product_id"],
    sequence_by=F.col("sequence_number"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "_rescued_data", "_ingested_at", "_source_file"],
    stored_as_scd_type=2,
)


# Silver shipments: AUTO CDC as SCD Type 1 keeps only the newest status per shipment
dp.create_streaming_table(name="silver_shipments_current", comment="Latest status per shipment")

dp.create_auto_cdc_flow(
    target="silver_shipments_current",
    source="bronze_shipment_updates",
    keys=["shipment_id"],
    sequence_by=F.col("status_time"),
    except_column_list=["_rescued_data", "_ingested_at", "_source_file"],
    stored_as_scd_type=1,
)


# Gold: a materialized view recomputes only what changed when it can (incremental refresh)
@dp.materialized_view(name="gold_daily_store_sales", comment="Revenue per store per day")
def gold_daily_store_sales():
    return (
        spark.read.table("silver_sales_events")
        .groupBy("sale_date", "store_id")
        .agg(
            F.count("*").alias("sale_count"),
            F.sum("quantity").alias("units_sold"),
            F.sum("sales_amount").alias("revenue"),
        )
    )


@dp.materialized_view(name="gold_supplier_delivery_performance", comment="On-time delivery rate per supplier")
def gold_supplier_delivery_performance():
    delivered = (
        spark.read.table("silver_shipments_current")
        .filter(F.col("status") == "DELIVERED")
        .withColumn("is_on_time", F.to_timestamp("delivered_at") <= F.to_timestamp("expected_at"))
    )
    return delivered.groupBy("supplier_id").agg(
        F.count("*").alias("delivered_shipment_count"),
        F.round(100 * F.avg(F.col("is_on_time").cast("int")), 1).alias("on_time_percentage"),
    )
