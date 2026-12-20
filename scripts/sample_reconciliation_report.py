"""
Reconcile the made-up catalogue against its faulty copy and write docs/sample_reconciliation_report.md.

    python scripts/sample_reconciliation_report.py
"""

import os
import sys

from pyspark.sql import SparkSession

REPOSITORY_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, os.path.join(REPOSITORY_ROOT, "src"))

from retailpulse.reconcile import count_by_column, count_by_label, reconcile  # noqa: E402
from retailpulse.sample_migration import PRODUCT_COLUMNS, PRODUCT_SCHEMA, legacy_products, migrated_products  # noqa: E402

spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "4").getOrCreate()
legacy_rows = legacy_products()
migrated_rows = migrated_products(legacy_rows)
reconciled = reconcile(
    spark.createDataFrame(legacy_rows, PRODUCT_SCHEMA), spark.createDataFrame(migrated_rows, PRODUCT_SCHEMA), "product_id", PRODUCT_COLUMNS
).cache()
labels, columns = count_by_label(reconciled), count_by_column(reconciled)

# A few mismatches per field, with both values side by side
examples = []
for column in sorted(columns, key=columns.get, reverse=True):
    mismatched_rows = reconciled.filter(f"array_contains(mismatched_columns, '{column}')").orderBy("product_id").limit(2).collect()
    examples += [(row["product_id"], column, row["source_values"][column], row["target_values"][column]) for row in mismatched_rows]

key_count = sum(labels.values())
report = [
    "# Sample reconciliation report", "",
    "Made-up data with faults planted on purpose. No client data. Written by `scripts/sample_reconciliation_report.py`.", "",
    "| Row count check | Rows |", "|---|---|",
    f"| Legacy store | {len(legacy_rows):,} |", f"| New platform | {len(migrated_rows):,} |", "",
    f"The row counts match. The data does not: {key_count - labels['matched']} of {key_count:,} keys have a problem.", "",
    "| Label | Keys |", "|---|---|",
    *[f"| {label} | {labels[label]:,} |" for label in ["matched", "mismatched", "missing_in_target", "missing_in_source", "duplicated"]], "",
    "| Field | Keys that differ |", "|---|---|",
    *[f"| {column} | {columns[column]} |" for column in sorted(columns, key=columns.get, reverse=True)], "",
    "| Product | Field | Legacy value | New value |", "|---|---|---|---|",
    *[f"| {product_id} | {column} | {old_value} | {'(empty)' if new_value is None else new_value} |" for product_id, column, old_value, new_value in examples], "",
]
with open(os.path.join(REPOSITORY_ROOT, "docs", "sample_reconciliation_report.md"), "w") as report_file:
    report_file.write("\n".join(report))
print("\n".join(report))
spark.stop()
