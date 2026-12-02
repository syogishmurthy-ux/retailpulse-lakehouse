"""
Data contract checks. Each check returns CheckResult rows; nothing here reads or writes tables,
so every rule is unit-testable. The monitoring notebook (08) feeds in real tables and saves results.
"""

from dataclasses import dataclass
from datetime import datetime

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class CheckResult:
    dataset: str
    check_name: str
    check_type: str
    severity: str
    passed: bool
    observed: str


def load_contract(path: str) -> dict:
    with open(path) as contract_file:
        return yaml.safe_load(contract_file)


# Schema: every contracted column exists with the promised type; extra columns are allowed (additive change)
def check_schema(dataset_df: DataFrame, contract: dict) -> list[CheckResult]:
    actual_types = {field.name: field.dataType.simpleString() for field in dataset_df.schema.fields}
    results = []
    for column in contract["schema"]:
        actual_type = actual_types.get(column["name"])
        results.append(CheckResult(
            dataset=contract["dataset"],
            check_name=f"schema.{column['name']}",
            check_type="schema",
            severity="critical",
            passed=actual_type == column["type"],
            observed=f"expected {column['type']}, found {actual_type or 'missing column'}",
        ))
    return results


# Nullability and uniqueness for each contracted column, computed in one pass over the table
def check_columns(dataset_df: DataFrame, contract: dict) -> list[CheckResult]:
    aggregations = [F.count(F.lit(1)).alias("row_count")]
    for column in contract["schema"]:
        if not column.get("nullable", True):
            aggregations.append(F.sum(F.col(column["name"]).isNull().cast("int")).alias(f"nulls__{column['name']}"))
        if column.get("unique"):
            aggregations.append(F.countDistinct(column["name"]).alias(f"distinct__{column['name']}"))
    stats = dataset_df.agg(*aggregations).first().asDict()

    results = []
    for column in contract["schema"]:
        if not column.get("nullable", True):
            null_count = stats[f"nulls__{column['name']}"] or 0
            results.append(CheckResult(contract["dataset"], f"not_null.{column['name']}", "nullability", "critical",
                                       null_count == 0, f"{null_count} nulls"))
        if column.get("unique"):
            duplicate_count = stats["row_count"] - stats[f"distinct__{column['name']}"]
            results.append(CheckResult(contract["dataset"], f"unique.{column['name']}", "uniqueness", "critical",
                                       duplicate_count == 0, f"{duplicate_count} duplicates"))
    return results


# Quality rules: count rows that break each SQL rule
def check_quality_rules(dataset_df: DataFrame, contract: dict) -> list[CheckResult]:
    rules = contract.get("quality", [])
    if not rules:
        return []
    failing_counts = dataset_df.agg(*[
        F.sum((~F.coalesce(F.expr(rule["sql"]), F.lit(False))).cast("int")).alias(rule["name"]) for rule in rules
    ]).first().asDict()
    return [
        CheckResult(contract["dataset"], f"quality.{rule['name']}", "quality", rule["severity"],
                    (failing_counts[rule["name"]] or 0) == 0, f"{failing_counts[rule['name']] or 0} failing rows")
        for rule in rules
    ]


# Freshness: the newest row must be younger than max_age_hours
def check_freshness(latest_timestamp: datetime | None, now: datetime, contract: dict) -> list[CheckResult]:
    freshness = contract.get("freshness")
    if not freshness:
        return []
    age_hours = None if latest_timestamp is None else round((now - latest_timestamp).total_seconds() / 3600, 1)
    passed = age_hours is not None and age_hours <= freshness["max_age_hours"]
    return [CheckResult(contract["dataset"], "freshness", "freshness", freshness["severity"], passed,
                        f"newest row is {age_hours} h old (limit {freshness['max_age_hours']} h)")]


# Volume: today's row count must be within max_deviation_percent of the recent daily average
def check_volume(rows_last_day: int, daily_rows_previous_week: list[int], contract: dict) -> list[CheckResult]:
    volume = contract.get("volume")
    if not volume or not daily_rows_previous_week:
        return []
    average_rows = sum(daily_rows_previous_week) / len(daily_rows_previous_week)
    deviation_percent = 100.0 if average_rows == 0 else round(abs(rows_last_day - average_rows) / average_rows * 100, 1)
    return [CheckResult(contract["dataset"], "volume", "volume", volume["severity"],
                        deviation_percent <= volume["max_deviation_percent"],
                        f"{rows_last_day} rows vs average {round(average_rows)} ({deviation_percent}% off)")]


def has_critical_failure(results: list[CheckResult]) -> bool:
    return any(result.severity == "critical" and not result.passed for result in results)
