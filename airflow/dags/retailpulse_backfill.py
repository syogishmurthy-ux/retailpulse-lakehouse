"""
Backfill: rebuild gold.daily_store_sales for a date range, one day per task.

Trigger from the UI with config, e.g. {"start_date": "2026-11-01", "end_date": "2026-11-30"}.

Each day is rebuilt with DELETE + INSERT for exactly that date (replace-one-partition pattern),
so running the same day twice gives the same result: the backfill is idempotent and safe to retry.
"""

from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator

catalog = Variable.get("retailpulse_catalog", default_var="retailpulse_dev")


# The two statements that replace one day of gold.daily_store_sales
def rebuild_statements_for_day(backfill_date: str) -> list[str]:
    delete_statement = f"DELETE FROM {catalog}.gold.daily_store_sales WHERE calendar_date = DATE'{backfill_date}'"
    insert_statement = f"""
        INSERT INTO {catalog}.gold.daily_store_sales
        WITH store_day_totals AS (
            SELECT
                sale_date_key,
                store_id,
                COUNT(*) AS sale_count,
                SUM(quantity) AS units_sold,
                SUM(sales_amount) AS revenue
            FROM {catalog}.gold.fact_sales
            WHERE sale_date_key = CAST(date_format(DATE'{backfill_date}', 'yyyyMMdd') AS INT)
            GROUP BY sale_date_key, store_id
        )

        SELECT
            dim_date.calendar_date,
            dim_store.store_name,
            dim_store.city,
            dim_store.region,
            store_day_totals.sale_count,
            store_day_totals.units_sold,
            store_day_totals.revenue,
            ROUND(store_day_totals.revenue / store_day_totals.sale_count, 2) AS average_basket_value
        FROM store_day_totals
        INNER JOIN {catalog}.gold.dim_date AS dim_date
            ON store_day_totals.sale_date_key = dim_date.date_key
        INNER JOIN {catalog}.gold.dim_store AS dim_store
            ON store_day_totals.store_id = dim_store.store_id
    """
    return [delete_statement, insert_statement]


with DAG(
    dag_id="retailpulse_backfill",
    description="Idempotent per-day rebuild of gold.daily_store_sales",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_tasks=4,
    params={"start_date": "2026-11-01", "end_date": "2026-11-07"},
    tags=["retailpulse", "backfill"],
) as dag:

    # Turn the requested range into one statement list per day, so each day is its own retryable task
    @task
    def build_daily_statements(**context) -> list[list[str]]:
        start_day = date.fromisoformat(context["params"]["start_date"])
        end_day = date.fromisoformat(context["params"]["end_date"])
        day_count = (end_day - start_day).days + 1
        return [rebuild_statements_for_day(str(start_day + timedelta(days=offset))) for offset in range(day_count)]

    # Dynamic task mapping: Airflow creates one task per day at runtime
    DatabricksSqlOperator.partial(
        task_id="rebuild_one_day",
        databricks_conn_id="databricks_default",
        retries=2,
    ).expand(sql=build_daily_statements())
