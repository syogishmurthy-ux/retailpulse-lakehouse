from retailpulse.reconcile import count_by_column, count_by_label, reconcile
from retailpulse.sample_migration import PLANTED_FAULTS, PRODUCT_COLUMNS, PRODUCT_SCHEMA, legacy_products, migrated_products

SCHEMA = "product_id string, unit_price double, category string"


def labels_by_key(reconciled_df):
    return {row["product_id"]: row["label"] for row in reconciled_df.collect()}


def test_every_key_gets_one_label(spark):
    source = spark.createDataFrame([("A", 1.0, "x"), ("B", 1.0, "x"), ("C", 1.0, "x"), ("D", 1.0, "x")], SCHEMA)
    target = spark.createDataFrame([("A", 1.0, "x"), ("B", 2.0, "x"), ("D", 1.0, "x"), ("D", 1.0, "x"), ("E", 1.0, "x")], SCHEMA)
    assert labels_by_key(reconcile(source, target, "product_id", ["unit_price", "category"])) == {
        "A": "matched", "B": "mismatched", "C": "missing_in_target", "D": "duplicated", "E": "missing_in_source",
    }


def test_nulls_are_compared_safely(spark):
    source = spark.createDataFrame([("A", None, "x"), ("B", 1.0, "x")], SCHEMA)
    target = spark.createDataFrame([("A", None, "x"), ("B", None, "x")], SCHEMA)
    assert labels_by_key(reconcile(source, target, "product_id", ["unit_price", "category"])) == {"A": "matched", "B": "mismatched"}


def test_planted_faults_are_all_found_even_though_row_counts_match(spark):
    legacy_rows = legacy_products()
    migrated_rows = migrated_products(legacy_rows)
    assert len(legacy_rows) == len(migrated_rows)

    reconciled = reconcile(
        spark.createDataFrame(legacy_rows, PRODUCT_SCHEMA), spark.createDataFrame(migrated_rows, PRODUCT_SCHEMA), "product_id", PRODUCT_COLUMNS
    ).cache()
    labels = count_by_label(reconciled)
    for label in ["missing_in_target", "missing_in_source", "duplicated"]:
        assert labels[label] == PLANTED_FAULTS[label]
    assert count_by_column(reconciled) == {column: PLANTED_FAULTS[column] for column in ["unit_price", "unit_of_measure", "category"]}
    assert labels["mismatched"] == 110
