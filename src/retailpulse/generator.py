"""
Synthetic data generator for RetailPulse.

Real source systems are messy, so this generator is messy on purpose:
duplicates, late events, bad quantities, out-of-order CDC rows and a new column
that appears after batch 3 (schema drift). Every one of these is a lesson.
"""

import json
import random
import uuid
from datetime import datetime, timedelta, timezone

CITIES_BY_REGION = {
    "south": ["Bengaluru", "Chennai", "Hyderabad", "Kochi"],
    "west": ["Mumbai", "Pune", "Ahmedabad"],
    "north": ["Delhi", "Jaipur", "Lucknow"],
    "east": ["Kolkata", "Bhubaneswar"],
}
CATEGORIES = ["grocery", "dairy", "beverages", "personal_care", "home_care", "snacks"]


class RetailDataGenerator:
    def __init__(self, seed: int = 42, store_count: int = 25, product_count: int = 200, supplier_count: int = 15):
        self.random = random.Random(seed)
        self.store_count = store_count
        self.product_count = product_count
        self.supplier_count = supplier_count
        self.product_sequence_number = 0
        self.current_product_prices = {}
        self.previous_change_by_product = {}
        self.latest_change_by_product = {}

    # Reference data: stores
    def stores(self) -> list[dict]:
        store_rows = []
        for store_number in range(1, self.store_count + 1):
            region = self.random.choice(list(CITIES_BY_REGION))
            store_rows.append({
                "store_id": f"S{store_number:03d}",
                "store_name": f"RetailPulse Store {store_number}",
                "city": self.random.choice(CITIES_BY_REGION[region]),
                "region": region,
                "opened_date": f"20{self.random.randint(15, 24)}-0{self.random.randint(1, 9)}-15",
            })
        return store_rows

    # Reference data: suppliers
    def suppliers(self) -> list[dict]:
        return [
            {
                "supplier_id": f"V{supplier_number:03d}",
                "supplier_name": f"Supplier {supplier_number}",
                "promised_lead_time_days": self.random.randint(2, 7),
            }
            for supplier_number in range(1, self.supplier_count + 1)
        ]

    # CDC feed for products: inserts first, then price/category updates and a few deletes
    def product_changes(self, batch_time: datetime, is_initial_load: bool) -> list[dict]:
        change_rows = []
        if is_initial_load:
            for product_number in range(1, self.product_count + 1):
                product_id = f"P{product_number:04d}"
                unit_price = round(self.random.uniform(10, 900), 2)
                self.current_product_prices[product_id] = unit_price
                change_rows.append(self._product_change_row(product_id, "INSERT", unit_price, batch_time))
            return change_rows

        changed_products = self.random.sample(sorted(self.current_product_prices), k=10)
        for product_id in changed_products:
            new_price = round(self.current_product_prices[product_id] * self.random.uniform(0.85, 1.2), 2)
            self.current_product_prices[product_id] = new_price
            change_rows.append(self._product_change_row(product_id, "UPDATE", new_price, batch_time))

        # Replay one older change (sources resend old events): same key and sequence as before
        replayed_product = changed_products[0]
        if replayed_product in self.previous_change_by_product:
            change_rows.append(dict(self.previous_change_by_product[replayed_product]))

        deleted_product = self.random.choice(sorted(self.current_product_prices))
        change_rows.append(self._product_change_row(deleted_product, "DELETE", None, batch_time))
        self.current_product_prices.pop(deleted_product)
        return change_rows

    def _product_change_row(self, product_id: str, operation: str, unit_price, batch_time: datetime) -> dict:
        self.product_sequence_number += 1
        product_number = int(product_id[1:])
        change_row = {
            "product_id": product_id,
            "operation": operation,
            "sequence_number": self.product_sequence_number,
            "product_name": f"Product {product_number}",
            "category": CATEGORIES[product_number % len(CATEGORIES)],
            "supplier_id": f"V{(product_number % self.supplier_count) + 1:03d}",
            "unit_price": unit_price,
            "changed_at": batch_time.isoformat(),
        }
        if product_id in self.latest_change_by_product:
            self.previous_change_by_product[product_id] = self.latest_change_by_product[product_id]
        self.latest_change_by_product[product_id] = change_row
        return change_row

    # Point-of-sale events with duplicates, late arrivals, bad rows and schema drift
    def sales_events(self, batch_time: datetime, batch_number: int, event_count: int = 2000) -> list[dict]:
        active_products = sorted(self.current_product_prices)
        event_rows = []
        for _ in range(event_count):
            event_time = batch_time - timedelta(minutes=self.random.randint(0, 59))
            # About 3% of events arrive late (up to 2 days old)
            if self.random.random() < 0.03:
                event_time = batch_time - timedelta(hours=self.random.randint(2, 48))
            product_id = self.random.choice(active_products)
            quantity = self.random.randint(1, 6)
            # About 1% of rows are bad: zero/negative quantity or missing store
            store_id = f"S{self.random.randint(1, self.store_count):03d}"
            if self.random.random() < 0.01:
                quantity = self.random.choice([0, -2])
            if self.random.random() < 0.005:
                store_id = None
            event_row = {
                "sale_event_id": str(uuid.UUID(int=self.random.getrandbits(128))),
                "store_id": store_id,
                "product_id": product_id,
                "quantity": quantity,
                "unit_price": self.current_product_prices[product_id],
                "event_time": event_time.isoformat(),
                "payment_type": self.random.choice(["upi", "card", "cash"]),
                # PII: about 30% of customers scan a loyalty card linked to their phone number
                "loyalty_phone": f"+91 9{self.random.randint(100000000, 999999999)}" if self.random.random() < 0.3 else None,
            }
            # Schema drift: a new column appears from batch 4 onwards
            if batch_number >= 4:
                event_row["promo_code"] = self.random.choice([None, "NEWYEAR10", "FESTIVE5"])
            event_rows.append(event_row)

        # About 2% exact duplicates (POS retries)
        duplicate_rows = self.random.sample(event_rows, k=max(1, event_count // 50))
        return event_rows + duplicate_rows

    # Shipment status updates: each shipment produces several rows over time
    def shipment_updates(self, batch_time: datetime, batch_number: int, shipment_count: int = 120) -> list[dict]:
        update_rows = []
        active_products = sorted(self.current_product_prices)
        for shipment_number in range(shipment_count):
            shipment_id = f"SH{batch_number:03d}{shipment_number:04d}"
            supplier_id = f"V{self.random.randint(1, self.supplier_count):03d}"
            shipped_at = batch_time - timedelta(days=self.random.randint(3, 8))
            expected_at = shipped_at + timedelta(days=self.random.randint(2, 7))
            base_row = {
                "shipment_id": shipment_id,
                "supplier_id": supplier_id,
                "store_id": f"S{self.random.randint(1, self.store_count):03d}",
                "product_id": self.random.choice(active_products),
                "quantity": self.random.randint(20, 200),
                "shipped_at": shipped_at.isoformat(),
                "expected_at": expected_at.isoformat(),
            }
            update_rows.append({**base_row, "status": "SHIPPED", "status_time": shipped_at.isoformat(), "delivered_at": None})
            update_rows.append({**base_row, "status": "IN_TRANSIT", "status_time": (shipped_at + timedelta(days=1)).isoformat(), "delivered_at": None})
            if self.random.random() < 0.8:
                delivered_at = expected_at + timedelta(hours=self.random.randint(-24, 72))
                update_rows.append({**base_row, "status": "DELIVERED", "status_time": delivered_at.isoformat(), "delivered_at": delivered_at.isoformat()})
        self.random.shuffle(update_rows)
        return update_rows


# Everything one batch produces; replaying earlier batches with the same seed reproduces the same state
def generate_batch(generator: RetailDataGenerator, batch_time: datetime, batch_number: int) -> dict[str, list[dict]]:
    rows_by_entity = {}
    if batch_number == 1:
        rows_by_entity["stores"] = generator.stores()
        rows_by_entity["suppliers"] = generator.suppliers()
    rows_by_entity["product_changes"] = generator.product_changes(batch_time, is_initial_load=(batch_number == 1))
    rows_by_entity["sales_events"] = generator.sales_events(batch_time, batch_number)
    rows_by_entity["shipment_updates"] = generator.shipment_updates(batch_time, batch_number)
    return rows_by_entity


def to_json_lines(rows: list[dict]) -> str:
    return "\n".join(json.dumps(row) for row in rows)


def batch_file_name(entity: str, batch_time: datetime) -> str:
    return f"{entity}_{batch_time.strftime('%Y%m%dT%H%M%S')}.json"


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)
