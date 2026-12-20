"""Made-up product catalogue and a "migrated" copy with known faults, for testing the reconciliation."""

import random

PRODUCT_COLUMNS = ["product_name", "category", "brand", "unit_of_measure", "pack_size", "unit_price", "country_of_origin", "is_active"]
PRODUCT_SCHEMA = (
    "product_id string, product_name string, category string, brand string, unit_of_measure string, "
    "pack_size int, unit_price double, country_of_origin string, is_active boolean"
)

# Faults planted in the migrated copy. 40 rows lost, 25 + 15 gained: the row counts still match.
PLANTED_FAULTS = {
    "missing_in_target": 40,
    "missing_in_source": 25,
    "duplicated": 15,
    "unit_price": 60,
    "unit_of_measure": 30,
    "category": 20,
}


def legacy_products(product_count: int = 5000, seed: int = 7) -> list[dict]:
    generator = random.Random(seed)
    return [
        {
            "product_id": f"P{product_number:05d}",
            "product_name": f"Product {product_number}",
            "category": generator.choice(["grocery", "dairy", "beverages", "personal_care", "home_care"]),
            "brand": f"Brand {generator.randint(1, 60)}",
            "unit_of_measure": generator.choice(["each", "kg", "litre"]),
            "pack_size": generator.choice([1, 2, 6, 12]),
            "unit_price": generator.randint(500, 90000) / 100,
            "country_of_origin": generator.choice(["IN", "GB", "DE", "VN"]),
            "is_active": generator.random() < 0.9,
        }
        for product_number in range(1, product_count + 1)
    ]


def migrated_products(legacy_rows: list[dict], seed: int = 11) -> list[dict]:
    generator = random.Random(seed)
    # Each faulty product carries exactly one fault, so the expected counts are exact
    faulty_rows = generator.sample(range(len(legacy_rows)), sum(PLANTED_FAULTS.values()) - PLANTED_FAULTS["missing_in_source"])
    positions = iter(faulty_rows)
    positions_by_fault = {
        fault: {next(positions) for _ in range(fault_count)}
        for fault, fault_count in PLANTED_FAULTS.items() if fault != "missing_in_source"
    }

    migrated_rows = []
    for position, legacy_row in enumerate(legacy_rows):
        if position in positions_by_fault["missing_in_target"]:
            continue
        migrated_row = dict(legacy_row)
        # Price came across off by one, unit came across empty, category fell back to a default
        if position in positions_by_fault["unit_price"]:
            migrated_row["unit_price"] = migrated_row["unit_price"] + 1
        if position in positions_by_fault["unit_of_measure"]:
            migrated_row["unit_of_measure"] = None
        if position in positions_by_fault["category"]:
            migrated_row["category"] = "unknown"
        migrated_rows.append(migrated_row)
        if position in positions_by_fault["duplicated"]:
            migrated_rows.append(dict(migrated_row))

    # Rows that exist only in the new platform
    for extra_number in range(1, PLANTED_FAULTS["missing_in_source"] + 1):
        migrated_rows.append({**legacy_rows[0], "product_id": f"X{extra_number:05d}"})
    return migrated_rows
