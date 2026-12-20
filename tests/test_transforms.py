from retailpulse.transforms import (
    SALES_QUALITY_RULES,
    add_days_of_cover,
    build_product_history_scd2,
    build_shipment_current_state,
    keep_latest_per_key,
    split_valid_and_quarantined,
    standardise_sales_events,
)


def test_keep_latest_per_key_keeps_newest_row(spark):
    input_df = spark.createDataFrame(
        [("SH1", "SHIPPED", 1), ("SH1", "DELIVERED", 3), ("SH1", "IN_TRANSIT", 2), ("SH2", "SHIPPED", 1)],
        ["shipment_id", "status", "status_order"],
    )
    result = {row.shipment_id: row.status for row in keep_latest_per_key(input_df, ["shipment_id"], "status_order").collect()}
    assert result == {"SH1": "DELIVERED", "SH2": "SHIPPED"}


def test_quarantine_catches_every_broken_rule(spark):
    raw_df = spark.createDataFrame(
        [
            ("e1", "S001", "P0001", 2, 10.0, "2026-12-01T10:00:00"),
            ("e2", None, "P0001", 2, 10.0, "2026-12-01T10:00:00"),
            ("e3", "S001", "P0001", -2, 10.0, "2026-12-01T10:00:00"),
            ("e4", None, "P0001", 0, 10.0, "2026-12-01T10:00:00"),
        ],
        ["sale_event_id", "store_id", "product_id", "quantity", "unit_price", "event_time"],
    )
    valid_df, quarantined_df = split_valid_and_quarantined(standardise_sales_events(raw_df), SALES_QUALITY_RULES)
    assert [row.sale_event_id for row in valid_df.collect()] == ["e1"]
    failed_rules_by_event = {row.sale_event_id: sorted(row.failed_rules) for row in quarantined_df.collect()}
    assert failed_rules_by_event["e2"] == ["store_id_present"]
    assert failed_rules_by_event["e3"] == ["quantity_positive"]
    assert failed_rules_by_event["e4"] == ["quantity_positive", "store_id_present"]


def test_sales_amount_is_quantity_times_price(spark):
    raw_df = spark.createDataFrame(
        [("e1", "S001", "P0001", 3, 19.99, "2026-12-01T10:00:00")],
        ["sale_event_id", "store_id", "product_id", "quantity", "unit_price", "event_time"],
    )
    row = standardise_sales_events(raw_df).collect()[0]
    assert float(row.sales_amount) == 59.97
    assert str(row.sale_date) == "2026-12-01"


def test_shipment_state_flags_late_delivery(spark):
    updates_df = spark.createDataFrame(
        [
            ("SH1", "SHIPPED", "2026-12-01T00:00:00", "2026-12-01T00:00:00", "2026-12-03T00:00:00", None),
            ("SH1", "DELIVERED", "2026-12-04T06:00:00", "2026-12-01T00:00:00", "2026-12-03T00:00:00", "2026-12-04T06:00:00"),
        ],
        ["shipment_id", "status", "status_time", "shipped_at", "expected_at", "delivered_at"],
    )
    row = build_shipment_current_state(updates_df).collect()[0]
    assert row.status == "DELIVERED"
    assert row.is_on_time is False
    assert row.delay_hours == 30.0


def test_scd2_history_handles_updates_deletes_and_replays(spark):
    changes_df = spark.createDataFrame(
        [
            ("P1", "INSERT", 1, 100.0, "2026-12-01T00:00:00"),
            ("P1", "UPDATE", 5, 120.0, "2026-12-02T00:00:00"),
            ("P1", "UPDATE", 5, 120.0, "2026-12-02T00:00:00"),
            ("P2", "INSERT", 2, 50.0, "2026-12-01T00:00:00"),
            ("P2", "DELETE", 6, None, "2026-12-03T00:00:00"),
        ],
        ["product_id", "operation", "sequence_number", "unit_price", "changed_at"],
    )
    history = {(row.product_id, row.sequence_number): row for row in build_product_history_scd2(changes_df).collect()}
    assert len(history) == 3
    assert history[("P1", 1)].is_current is False
    assert history[("P1", 5)].is_current is True
    assert history[("P1", 5)].valid_to is None
    assert history[("P2", 2)].is_current is False


def test_days_of_cover_risk_bands(spark):
    inventory_df = spark.createDataFrame([("A", 10, 5.0), ("B", 50, 10.0), ("C", 100, 5.0), ("D", 5, 0.0)], ["sku", "stock", "daily_units"])
    risk = {row.sku: row.stockout_risk for row in add_days_of_cover(inventory_df, "stock", "daily_units").collect()}
    assert risk == {"A": "HIGH", "B": "MEDIUM", "C": "LOW", "D": "LOW"}
