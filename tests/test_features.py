from datetime import date, timedelta

from retailpulse.transforms import build_demand_features


def test_lag_and_rolling_features_only_look_backwards(spark):
    start_day = date(2026, 12, 1)
    rows = [("S001", "P0001", start_day + timedelta(days=offset), units) for offset, units in enumerate([10, 20, 30, 40, 50, 60, 70, 80, 90])]
    daily_units_df = spark.createDataFrame(rows, ["store_id", "product_id", "sale_date", "units_sold"])
    features = {row.sale_date.day: row for row in build_demand_features(daily_units_df).collect()}
    assert features[1].units_sold_previous_day is None
    assert features[2].units_sold_previous_day == 10
    assert features[8].units_sold_same_day_last_week == 10
    # Day 8's average uses days 1-7 only (10..70), never day 8 itself: no leakage of the value we predict
    assert features[8].average_units_previous_seven_days == 40.0
    assert features[6].is_weekend is True  # 6 Dec 2026 is a Sunday
