# BigQuery: the same lakehouse on Google's warehouse

## Lesson
**Simple picture:** BigQuery is a giant library where you never pay rent for shelves, only for the pages you read. Read fewer pages (columns, days) and the query costs less. There are no servers to start: you send SQL, Google lends you thousands of workers (slots) for a few seconds.

**Interview words:** separation of storage (Colossus, columnar Capacitor format) and compute (Dremel, slots), on-demand pricing by **bytes scanned** vs capacity pricing (slot reservations), partitioning (by date / ingestion time / integer range), clustering (sorted blocks, up to 4 columns), partition pruning, `require_partition_filter`, dry runs, materialized views, BI Engine, streaming inserts vs Storage Write API.

## Databricks ↔ BigQuery

| Concept | Databricks | BigQuery |
|---|---|---|
| Storage format | Delta (Parquet + log) | Capacitor (managed, columnar) |
| Compute | clusters / serverless / SQL warehouses | slots, fully serverless |
| Billing driver | compute time (DBUs) | bytes scanned (on-demand) or slots |
| Layout for skipping | liquid clustering, Z-order, partitions | partitioning + clustering |
| Schema drift on load | Auto Loader `addNewColumns` | `--schema_update_option=ALLOW_FIELD_ADDITION` |
| Upserts | `MERGE` | `MERGE` |
| Streaming | Structured Streaming | Storage Write API, Pub/Sub → Dataflow (PR #19) |

## Run it (BigQuery sandbox: free, no card)
1. console.cloud.google.com → create a project → open BigQuery (sandbox is automatic without billing).
2. Install the gcloud CLI, then:
```bash
gcloud auth login
gcloud config set project <PROJECT_ID>
pip install -e .            # or: export PYTHONPATH=src
PROJECT_ID=<PROJECT_ID> ./bigquery/load_raw.sh
bq query --use_legacy_sql=false < bigquery/sql/01_silver.sql
bq query --use_legacy_sql=false < bigquery/sql/02_gold.sql
PROJECT_ID=<PROJECT_ID> ./bigquery/cost_lab.sh
```
**Sandbox limit:** tables expire after 60 days. Fine for learning.

## Cost lab: what to look for
| Query | What changes the bytes |
|---|---|
| `SELECT *` | every column, every day: the most expensive |
| two columns | columnar storage: you pay only for the columns you name |
| + one day | **partition pruning**: other days are never read |
| + one store | **clustering**: blocks for other stores are skipped (shows in bytes billed, not always in the dry run) |
| day via subquery | pruning can't happen at planning time, so the estimate covers all partitions |

## Checkpoint questions
1. Why is `SELECT *` with `LIMIT 10` still expensive in BigQuery?
2. Partition by `sale_date` and cluster by `store_id`: why not partition by `store_id`?
3. When would you switch from on-demand pricing to slot reservations?
4. The silver SCD2 uses a self-join instead of `LEAD()`. Which is cheaper at 1 billion rows, and why?
