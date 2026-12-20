from retailpulse.cdc import debezium_event_to_product_change

PRODUCT_ROW = {"product_id": "P0001", "product_name": "Product 1", "category": "dairy", "supplier_id": "V002", "unit_price": 45.5}


def make_event(op, before, after, lsn=1000):
    return {"op": op, "before": before, "after": after, "source": {"lsn": lsn, "ts_ms": 1764633600000}, "ts_ms": 1764633600123}


def test_snapshot_and_create_become_inserts():
    assert debezium_event_to_product_change(make_event("r", None, PRODUCT_ROW))["operation"] == "INSERT"
    assert debezium_event_to_product_change(make_event("c", None, PRODUCT_ROW))["operation"] == "INSERT"


def test_update_uses_the_after_image_and_lsn_as_sequence():
    updated_row = {**PRODUCT_ROW, "unit_price": 50.0}
    change = debezium_event_to_product_change(make_event("u", PRODUCT_ROW, updated_row, lsn=2048))
    assert change["operation"] == "UPDATE"
    assert change["unit_price"] == 50.0
    assert change["sequence_number"] == 2048
    assert change["changed_at"].startswith("2025-12-02T00:00:00")


def test_delete_uses_the_before_image():
    change = debezium_event_to_product_change(make_event("d", PRODUCT_ROW, None))
    assert change["operation"] == "DELETE"
    assert change["product_id"] == "P0001"
    assert change["unit_price"] is None


def test_tombstone_is_ignored():
    assert debezium_event_to_product_change(None) is None
