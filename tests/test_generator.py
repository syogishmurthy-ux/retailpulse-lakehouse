from datetime import datetime, timezone

from retailpulse.generator import RetailDataGenerator, generate_batch


def test_generator_injects_the_mess_we_teach_with():
    generator = RetailDataGenerator(seed=7)
    batch_time = datetime(2026, 12, 1, tzinfo=timezone.utc)
    generator.product_changes(batch_time, is_initial_load=True)
    early_sales = generator.sales_events(batch_time, batch_number=1, event_count=500)
    late_sales = generator.sales_events(batch_time, batch_number=4, event_count=500)
    assert len(early_sales) > 500
    assert len({row["sale_event_id"] for row in early_sales}) == 500
    assert "promo_code" not in early_sales[0]
    assert "promo_code" in late_sales[0]
    updates = generator.product_changes(batch_time, is_initial_load=False)
    assert {"UPDATE", "DELETE"} <= {row["operation"] for row in updates}


def test_same_seed_replays_the_same_history():
    batch_time = datetime(2026, 12, 1, tzinfo=timezone.utc)
    first_run = RetailDataGenerator(seed=42)
    second_run = RetailDataGenerator(seed=42)
    for batch_number in range(1, 4):
        first_batch = generate_batch(first_run, batch_time, batch_number)
        second_batch = generate_batch(second_run, batch_time, batch_number)
    assert first_batch == second_batch


def test_some_sales_carry_a_loyalty_phone_number():
    generator = RetailDataGenerator(seed=11)
    batch_time = datetime(2026, 12, 1, tzinfo=timezone.utc)
    generator.product_changes(batch_time, is_initial_load=True)
    phones = [row["loyalty_phone"] for row in generator.sales_events(batch_time, batch_number=1, event_count=1000)]
    share_with_phone = sum(phone is not None for phone in phones) / len(phones)
    assert 0.2 < share_with_phone < 0.4
    assert all(phone.startswith("+91 9") and len(phone) == 14 for phone in phones if phone)
