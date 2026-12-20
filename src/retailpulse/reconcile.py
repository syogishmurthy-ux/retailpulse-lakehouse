"""
Compare two copies of the same table, field by field, and label every business key.

Equal row counts can hide wrong records, so each key gets exactly one label:
matched, mismatched, missing_in_target, missing_in_source or duplicated.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


# One row per key with its row count and its attribute values packed into one struct
def _one_row_per_key(input_df: DataFrame, key_column: str, compare_columns: list[str], side: str) -> DataFrame:
    return input_df.groupBy(key_column).agg(
        F.count("*").alias(f"{side}_row_count"),
        F.first(F.struct(*compare_columns)).alias(f"{side}_values"),
    )


# Full outer join on the business key, then label the key and list the fields that differ
def reconcile(source_df: DataFrame, target_df: DataFrame, key_column: str, compare_columns: list[str]) -> DataFrame:
    source_keys = _one_row_per_key(source_df, key_column, compare_columns, "source")
    target_keys = _one_row_per_key(target_df, key_column, compare_columns, "target")

    # Null-safe comparison: null against a value is a difference, null against null is not
    differing_columns = F.array_compact(F.array(*[
        F.when(~F.col(f"source_values.{column}").eqNullSafe(F.col(f"target_values.{column}")), F.lit(column))
        for column in compare_columns
    ]))

    # A duplicated key has no single row to compare, so that label is decided first
    label = (
        F.when((F.coalesce("source_row_count", F.lit(0)) > 1) | (F.coalesce("target_row_count", F.lit(0)) > 1), "duplicated")
        .when(F.col("target_row_count").isNull(), "missing_in_target")
        .when(F.col("source_row_count").isNull(), "missing_in_source")
        .when(F.size("differing_columns") > 0, "mismatched")
        .otherwise("matched")
    )
    return (
        source_keys.join(target_keys, key_column, "full_outer")
        .withColumn("differing_columns", differing_columns)
        .withColumn("label", label)
        .withColumn("mismatched_columns", F.when(F.col("label") == "mismatched", F.col("differing_columns")))
        .select(key_column, "label", "mismatched_columns", "source_values", "target_values")
    )


# How many keys received each label
def count_by_label(reconciled_df: DataFrame) -> dict[str, int]:
    return {row["label"]: row["count"] for row in reconciled_df.groupBy("label").count().collect()}


# How many mismatched keys each field is responsible for
def count_by_column(reconciled_df: DataFrame) -> dict[str, int]:
    mismatches = reconciled_df.select(F.explode("mismatched_columns").alias("column_name"))
    return {row["column_name"]: row["count"] for row in mismatches.groupBy("column_name").count().collect()}
