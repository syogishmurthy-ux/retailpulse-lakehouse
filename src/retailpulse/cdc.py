"""
Turn Debezium change events into the product_changes format the lakehouse already understands.

A Debezium event (JSON converter, schemas disabled) looks like:
    {"before": {...} | null, "after": {...} | null,
     "source": {"lsn": 123, "ts_ms": 1733130000000, ...},
     "op": "c" | "u" | "d" | "r", "ts_ms": 1733130000123}

op codes: c = create, u = update, d = delete, r = read (row from the initial snapshot).
"""

from datetime import datetime, timezone

DEBEZIUM_OPERATION_TO_CHANGE = {"c": "INSERT", "r": "INSERT", "u": "UPDATE", "d": "DELETE"}


# One Debezium event -> one product_changes row; tombstones (value = None) return None
def debezium_event_to_product_change(event: dict | None) -> dict | None:
    if event is None:
        return None
    operation = DEBEZIUM_OPERATION_TO_CHANGE[event["op"]]
    row_image = event["before"] if operation == "DELETE" else event["after"]
    source_metadata = event["source"]
    changed_at = datetime.fromtimestamp(source_metadata["ts_ms"] / 1000, tz=timezone.utc)
    return {
        "product_id": row_image["product_id"],
        "operation": operation,
        # The WAL position (LSN) only ever increases, so it is a safe ordering key for changes
        "sequence_number": source_metadata["lsn"],
        "product_name": row_image["product_name"],
        "category": row_image["category"],
        "supplier_id": row_image["supplier_id"],
        "unit_price": None if operation == "DELETE" else row_image["unit_price"],
        "changed_at": changed_at.isoformat(),
    }
