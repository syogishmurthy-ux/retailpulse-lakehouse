# Snowflake: the same model on Snowflake

## Lesson
**Simple picture:** Snowflake keeps all data in one shared store and lets you rent "virtual warehouses" (compute) by the second. Ten teams can query the same table with ten separate warehouses and never slow each other down.

**Interview words:** storage/compute separation, virtual warehouses (sizes, auto-suspend, multi-cluster), micro-partitions + pruning, clustering keys, VARIANT and schema-on-read, stages + `COPY INTO` (load history = idempotent loads), Snowpipe, **Streams** (CDC on a table), **Tasks** (scheduled SQL, DAGs of tasks), **Dynamic Tables** (declarative incremental), Time Travel, Fail-safe, zero-copy clone, credits and resource monitors.

## Databricks ↔ Snowflake ↔ BigQuery

| Concept | Databricks | Snowflake | BigQuery |
|---|---|---|---|
| Incremental file load | Auto Loader | `COPY INTO` / Snowpipe | `bq load` / Data Transfer |
| Semi-structured | STRUCT / VARIANT | VARIANT (`record:field::type`) | JSON / STRUCT |
| Incremental processing | streaming tables, CDF | Streams + Tasks | MERGE on schedule / Dataform |
| Declarative refresh | materialized views | Dynamic Tables | materialized views |
| History | Delta time travel | Time Travel (+ Fail-safe) | time travel (7 days) |
| Cheap environment copy | shallow clone | zero-copy clone | table snapshots / clones |
| Billing | DBUs | credits per warehouse-second | bytes scanned or slots |

## Run it ($400 / 30-day trial, no card)
1. signup.snowflake.com → Enterprise edition, AWS or GCP, region near you.
2. Install the Snowflake CLI: `pip install snowflake-cli`, then `snow connection add` (account, user, password).
3. From the repo root:
```bash
python -m retailpulse.cli --batches 7 --output data
snow sql -f snowflake/sql/00_setup.sql
snow sql -f snowflake/sql/01_load.sql
snow sql -f snowflake/sql/02_streams_tasks.sql
snow sql -f snowflake/sql/03_dynamic_tables.sql
snow sql -f snowflake/sql/04_time_travel_and_clone.sql
```
**Cost safety:** XSMALL warehouse, 60-second auto-suspend, tasks left suspended unless you resume them. Suspend dynamic tables when you're done: `ALTER DYNAMIC TABLE gold.daily_store_sales SUSPEND;`

## Your work connection
Your freelance project migrates Snowflake → Databricks. This folder is the "before" picture: map each object here to its Databricks equivalent (table above) and you have the migration checklist.

## Checkpoint questions
1. What happens to a stream's offset if the task's MERGE fails halfway?
2. Why does `COPY INTO` skip a file it already loaded, and for how long?
3. Dynamic table refresh mode is FULL for `silver.product_history`. Why might Snowflake refuse to do it incrementally?
4. Zero-copy clone of prod for SIT: what costs money and when?
