"""
Pure DataFrame transformations used by notebooks and the Lakeflow pipeline.

Rule: no reads, no writes, no table names in this file. Input DataFrame in,
DataFrame out. That is what makes the logic unit-testable on a laptop.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

SALES_QUALITY_RULES = {
    "store_id_present": "store_id IS NOT NULL",
    "product_id_present": "product_id IS NOT NULL",
    "quantity_positive": "quantity > 0",
    "unit_price_positive": "unit_price > 0",
    "event_time_present": "event_time IS NOT NULL",
}


# Keep exactly one row per business key: the latest one by the ordering column
def keep_latest_per_key(input_df: DataFrame, key_columns: list[str], order_column: str) -> DataFrame:
    latest_first = Window.partitionBy(*key_columns).orderBy(F.col(order_column).desc())
    return (
        input_df
        .withColumn("row_position", F.row_number().over(latest_first))
        .filter(F.col("row_position") == 1)
        .drop("row_position")
    )


# Give raw sales events proper types and a derived sales amount
def standardise_sales_events(raw_sales_df: DataFrame) -> DataFrame:
    return (
        raw_sales_df
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
        .withColumn("sales_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))
        .withColumn("sale_date", F.to_date("event_time"))
    )


# Split rows into valid and quarantined; quarantined rows carry the names of the rules they broke
def split_valid_and_quarantined(input_df: DataFrame, quality_rules: dict[str, str]) -> tuple[DataFrame, DataFrame]:
    failed_rule_flags = [
        F.when(~F.coalesce(F.expr(rule_expression), F.lit(False)), F.lit(rule_name))
        for rule_name, rule_expression in quality_rules.items()
    ]
    checked_df = input_df.withColumn("failed_rules", F.array_compact(F.array(*failed_rule_flags)))
    valid_df = checked_df.filter(F.size("failed_rules") == 0).drop("failed_rules")
    quarantined_df = checked_df.filter(F.size("failed_rules") > 0)
    return valid_df, quarantined_df


# Latest known state of every shipment, with on-time and in-full style metrics
def build_shipment_current_state(shipment_updates_df: DataFrame) -> DataFrame:
    typed_updates = (
        shipment_updates_df
        .withColumn("status_time", F.to_timestamp("status_time"))
        .withColumn("shipped_at", F.to_timestamp("shipped_at"))
        .withColumn("expected_at", F.to_timestamp("expected_at"))
        .withColumn("delivered_at", F.to_timestamp("delivered_at"))
    )
    latest_status = keep_latest_per_key(typed_updates, ["shipment_id"], "status_time")
    return (
        latest_status
        .withColumn("is_delivered", F.col("status") == "DELIVERED")
        .withColumn(
            "is_on_time",
            F.when(F.col("is_delivered"), F.col("delivered_at") <= F.col("expected_at")),
        )
        .withColumn(
            "delay_hours",
            F.when(
                F.col("is_delivered"),
                (F.unix_timestamp("delivered_at") - F.unix_timestamp("expected_at")) / 3600,
            ).cast("double"),
        )
    )


# Turn a product CDC feed into SCD Type 2 history (batch version of AUTO CDC, used to teach the logic)
def build_product_history_scd2(product_changes_df: DataFrame) -> DataFrame:
    ordered_by_sequence = Window.partitionBy("product_id").orderBy("sequence_number")
    # Replayed events share key + sequence number, so drop them before building history
    return (
        product_changes_df
        .dropDuplicates(["product_id", "sequence_number"])
        .withColumn("changed_at", F.to_timestamp("changed_at"))
        .withColumn("next_sequence_number", F.lead("sequence_number").over(ordered_by_sequence))
        .withColumn("valid_from", F.col("changed_at"))
        .withColumn("valid_to", F.lead("changed_at").over(ordered_by_sequence))
        .withColumn("is_current", F.col("next_sequence_number").isNull() & (F.col("operation") != "DELETE"))
        .filter(F.col("operation") != "DELETE")
        .drop("next_sequence_number", "operation")
    )


# Days of cover = stock on hand divided by average daily units sold
def add_days_of_cover(inventory_df: DataFrame, stock_column: str, average_daily_units_column: str) -> DataFrame:
    return inventory_df.withColumn(
        "days_of_cover",
        F.when(
            F.col(average_daily_units_column) > 0,
            F.round(F.col(stock_column) / F.col(average_daily_units_column), 1),
        ),
    ).withColumn(
        "stockout_risk",
        F.when(F.col("days_of_cover") < 3, "HIGH")
        .when(F.col("days_of_cover") < 7, "MEDIUM")
        .otherwise("LOW"),
    )


# Revenue per store in fixed (tumbling) time windows; the watermark bounds how late an event may arrive
def windowed_store_sales(sales_df: DataFrame, window_duration: str, watermark_delay: str) -> DataFrame:
    return (
        sales_df
        .withWatermark("event_time", watermark_delay)
        .groupBy(F.window("event_time", window_duration).alias("time_window"), "store_id")
        .agg(
            F.count("*").alias("sale_count"),
            F.sum("quantity").alias("units_sold"),
            F.sum("sales_amount").alias("revenue"),
        )
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "store_id",
            "sale_count",
            "units_sold",
            "revenue",
        )
    )


# Demand-forecasting features per store x product x day: yesterday, same day last week, 7-day average
def build_demand_features(daily_units_df: DataFrame) -> DataFrame:
    history = Window.partitionBy("store_id", "product_id").orderBy("sale_date")
    previous_seven_days = history.rowsBetween(-7, -1)
    return (
        daily_units_df
        .withColumn("units_sold_previous_day", F.lag("units_sold", 1).over(history))
        .withColumn("units_sold_same_day_last_week", F.lag("units_sold", 7).over(history))
        .withColumn("average_units_previous_seven_days", F.round(F.avg("units_sold").over(previous_seven_days), 2))
        .withColumn("day_of_week", F.dayofweek("sale_date"))
        .withColumn("is_weekend", F.dayofweek("sale_date").isin(1, 7))
    )
