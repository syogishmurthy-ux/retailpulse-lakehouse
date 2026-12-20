from datetime import datetime

from retailpulse.transforms import windowed_store_sales


def test_sales_fall_into_five_minute_windows(spark):
    sales_df = spark.createDataFrame(
        [
            ("S001", datetime(2026, 12, 1, 10, 1), 2, 20.0),
            ("S001", datetime(2026, 12, 1, 10, 4), 1, 10.0),
            ("S001", datetime(2026, 12, 1, 10, 6), 3, 30.0),
            ("S002", datetime(2026, 12, 1, 10, 2), 1, 5.0),
        ],
        ["store_id", "event_time", "quantity", "sales_amount"],
    )
    windows = {
        (row.store_id, row.window_start.strftime("%H:%M")): row.revenue
        for row in windowed_store_sales(sales_df, "5 minutes", "10 minutes").collect()
    }
    assert windows == {("S001", "10:00"): 30.0, ("S001", "10:05"): 30.0, ("S002", "10:00"): 5.0}
