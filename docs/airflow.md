# Orchestration with Airflow

## Lesson
**Simple picture:** Airflow is the project manager with a calendar. It doesn't do the work; it says *when* each job starts, *what* must finish first, retries when someone fails, and raises the alarm.

**Interview words:** DAG, task, operator, sensor, scheduler, `catchup` and backfills, `max_active_runs`, retries with exponential backoff, SLAs, idempotent tasks, dynamic task mapping, XCom.

## Airflow vs Databricks Workflows

| | Databricks Workflows (our bundle job) | Airflow |
|---|---|---|
| Best at | orchestrating Databricks tasks | orchestrating **many** systems (Databricks + Snowflake + APIs + dbt) |
| Lives | inside the workspace | separate service |
| Backfills | repair runs, job parameters | first-class: `catchup`, date-range DAG runs, mapped tasks |
| When to choose | Databricks-only platforms | multi-platform companies (most of them) |

## The two DAGs

| DAG | What it does | Pattern to learn |
|---|---|---|
| `retailpulse_daily` | triggers the Databricks job, then checks freshness and revenue reconciliation | orchestrate + verify; failure callback for alerting |
| `retailpulse_backfill` | rebuilds `gold.daily_store_sales` for a date range, one task per day | dynamic task mapping, idempotent DELETE + INSERT per day |

## Run it

```bash
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com
export DATABRICKS_TOKEN=<token>
export DATABRICKS_SQL_HTTP_PATH=/sql/1.0/warehouses/<id>   # SQL Warehouses → your warehouse → Connection details
export RETAILPULSE_JOB_ID=<id>                              # Jobs → retailpulse-daily-dev → Job ID
docker compose -f airflow/docker-compose.yml up -d
docker logs retailpulse-airflow 2>&1 | grep -i password    # admin login
# open http://localhost:8081
```

## Checkpoint questions
1. Why is `max_active_runs=1` important for a job that MERGEs into the same tables?
2. A backfill of 30 days fails on day 17. What do you rerun, and why is that safe?
3. Why put the freshness check in Airflow rather than inside the Databricks job?
4. `catchup=True` with `start_date` 6 months ago: what happens when you unpause the DAG?
