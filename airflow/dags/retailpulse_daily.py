"""
Daily orchestration from Airflow: trigger the Databricks job, then verify the data is fresh.

Airflow owns WHEN and IN WHAT ORDER; Databricks owns HOW the data is processed.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator


# Called when any task fails after its retries; swap print for Slack/email/PagerDuty in a real team
def notify_failure(context):
    task_instance = context["task_instance"]
    print(f"ALERT: {task_instance.dag_id}.{task_instance.task_id} failed for {context['ds']}: {task_instance.log_url}")


default_arguments = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_failure_callback": notify_failure,
}

catalog = Variable.get("retailpulse_catalog", default_var="retailpulse_dev")

with DAG(
    dag_id="retailpulse_daily",
    description="Bronze -> silver -> gold on Databricks, then freshness check",
    start_date=datetime(2026, 12, 1),
    schedule="30 0 * * *",  # 00:30 UTC = 06:00 IST
    catchup=False,
    max_active_runs=1,
    default_args=default_arguments,
    tags=["retailpulse", "databricks"],
) as dag:

    # Trigger the bundle-deployed job and wait for it to finish
    run_lakehouse_job = DatabricksRunNowOperator(
        task_id="run_lakehouse_job",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.retailpulse_job_id }}",
        execution_timeout=timedelta(hours=1),
    )

    # Fail the run if silver has not received data in the last 26 hours (freshness SLA)
    check_silver_freshness = DatabricksSqlOperator(
        task_id="check_silver_freshness",
        databricks_conn_id="databricks_default",
        sql=f"""
            SELECT assert_true(
                MAX(_ingested_at) >= current_timestamp() - INTERVAL 26 HOURS,
                'silver.sales_events is stale'
            )
            FROM {catalog}.silver.sales_events
        """,
    )

    # Fail the run if gold revenue does not reconcile with silver
    check_gold_reconciles = DatabricksSqlOperator(
        task_id="check_gold_reconciles",
        databricks_conn_id="databricks_default",
        sql=f"""
            WITH silver_revenue AS (
                SELECT SUM(sales_amount) AS total_revenue FROM {catalog}.silver.sales_events
            ),
            gold_revenue AS (
                SELECT SUM(sales_amount) AS total_revenue FROM {catalog}.gold.fact_sales
            )
            SELECT assert_true(
                silver_revenue.total_revenue = gold_revenue.total_revenue,
                'gold revenue does not match silver'
            )
            FROM silver_revenue
            CROSS JOIN gold_revenue
        """,
    )

    run_lakehouse_job >> [check_silver_freshness, check_gold_reconciles]
