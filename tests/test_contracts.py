from datetime import datetime
from decimal import Decimal

from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType

from retailpulse.contracts import (
    check_columns,
    check_freshness,
    check_quality_rules,
    check_schema,
    check_volume,
    has_critical_failure,
    load_contract,
)

CONTRACT = {
    "dataset": "silver.sales_events",
    "schema": [
        {"name": "sale_event_id", "type": "string", "nullable": False, "unique": True},
        {"name": "quantity", "type": "int", "nullable": False},
        {"name": "unit_price", "type": "decimal(10,2)", "nullable": False},
    ],
    "quality": [{"name": "quantity_positive", "sql": "quantity > 0", "severity": "critical"}],
    "freshness": {"max_age_hours": 26, "severity": "critical"},
    "volume": {"max_deviation_percent": 50, "severity": "warning"},
}

SCHEMA = StructType([
    StructField("sale_event_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DecimalType(10, 2)),
])


def results_by_name(results):
    return {result.check_name: result for result in results}


def test_schema_check_catches_type_change_and_missing_column(spark):
    wrong_schema = StructType([StructField("sale_event_id", StringType()), StructField("quantity", StringType())])
    results = results_by_name(check_schema(spark.createDataFrame([], wrong_schema), CONTRACT))
    assert results["schema.sale_event_id"].passed
    assert not results["schema.quantity"].passed
    assert "missing column" in results["schema.unit_price"].observed


def test_column_checks_count_nulls_and_duplicates(spark):
    rows = [("e1", 1, Decimal("1.00")), ("e1", None, Decimal("2.00")), ("e2", 3, Decimal("3.00"))]
    results = results_by_name(check_columns(spark.createDataFrame(rows, SCHEMA), CONTRACT))
    assert results["unique.sale_event_id"].observed == "1 duplicates"
    assert results["not_null.quantity"].observed == "1 nulls"
    assert results["not_null.unit_price"].passed


def test_quality_rule_counts_failing_rows(spark):
    rows = [("e1", 1, Decimal("1.00")), ("e2", -1, Decimal("1.00")), ("e3", 0, Decimal("1.00"))]
    result = check_quality_rules(spark.createDataFrame(rows, SCHEMA), CONTRACT)[0]
    assert not result.passed
    assert result.observed == "2 failing rows"
    assert has_critical_failure([result])


def test_freshness_passes_within_limit_and_fails_when_stale_or_empty():
    now = datetime(2026, 12, 2, 12, 0)
    assert check_freshness(datetime(2026, 12, 2, 1, 0), now, CONTRACT)[0].passed
    assert not check_freshness(datetime(2026, 11, 30, 12, 0), now, CONTRACT)[0].passed
    assert not check_freshness(None, now, CONTRACT)[0].passed


def test_volume_flags_big_drops_as_warning_not_critical():
    result = check_volume(300, [1000, 1100, 900], CONTRACT)[0]
    assert not result.passed
    assert result.severity == "warning"
    assert not has_critical_failure([result])
    assert check_volume(950, [1000, 1100, 900], CONTRACT)[0].passed


# An unquoted decimal(10,2) in YAML is silently cut at the comma, so check the real files
def test_contract_files_keep_full_decimal_types():
    contract = load_contract("contracts/silver_sales_events.yml")
    declared_types = str(contract)
    assert "decimal(10,2)" in declared_types
    assert "decimal(12,2)" in declared_types
