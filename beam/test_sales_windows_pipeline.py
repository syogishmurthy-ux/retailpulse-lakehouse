"""Run with: pytest beam/  (needs apache-beam; kept out of the main CI suite because Beam is a heavy install)."""

import json

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from beam.sales_windows_pipeline import StoreRevenuePerWindow


def sale(event_id, store_id, minute, quantity=1, unit_price=10.0):
    return json.dumps({
        "sale_event_id": event_id, "store_id": store_id, "product_id": "P0001",
        "quantity": quantity, "unit_price": unit_price, "event_time": f"2026-12-01T10:{minute:02d}:00+00:00",
    })


def test_windows_dedup_and_quality_rules():
    messages = [
        sale("e1", "S001", 1, quantity=2),
        sale("e1", "S001", 1, quantity=2),     # duplicate POS retry: counted once
        sale("e2", "S001", 4),
        sale("e3", "S001", 6),                 # next window
        sale("e4", "S002", 2, quantity=0),     # invalid: dropped
        sale("e5", "S002", 3),
    ]
    with TestPipeline() as pipeline:
        results = (
            pipeline
            | beam.Create(messages)
            | StoreRevenuePerWindow()
            | beam.Map(lambda row: (row["store_id"], row["window_start"][11:16], row["sale_count"], row["revenue"]))
        )
        assert_that(results, equal_to([
            ("S001", "10:00", 2, 30.0),
            ("S001", "10:05", 1, 10.0),
            ("S002", "10:00", 1, 10.0),
        ]))
