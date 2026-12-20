# dbt: the gold layer as tested, documented SQL models

## Lesson
**Simple picture:** dbt turns a folder of SELECT statements into tables, in the right order, with tests. You write `SELECT`; dbt writes the `CREATE TABLE`, works out dependencies from `ref()`, and draws the lineage graph.

**Interview words:** models, `ref()` and `source()`, materializations (view / table / incremental / ephemeral), incremental strategies (append / merge / insert_overwrite), snapshots (SCD2), generic and singular tests, source freshness, docs and lineage.

## Layout
| Folder | Contents |
|---|---|
| `models/staging` | one view per silver table: rename and type only |
| `models/marts` | `dim_product`, `dim_store`, `fct_sales` (incremental MERGE), `daily_store_sales`, `supplier_delivery_performance` |
| `snapshots` | `product_price_snapshot.yml`: dbt's SCD2 on `stg_current_product_prices` |
| `tests` | revenue reconciliation (singular test) |

Tables land in `retailpulse_dev.dbt_staging`, `dbt_gold` and `dbt_snapshots`, next to the notebook-built `gold`, so you can compare both.

## Run it
```bash
pip install dbt-core==1.12.8 dbt-databricks==1.9.1   # versions this project was parsed with
cp dbt/profiles.example.yml ~/.dbt/profiles.yml
export DATABRICKS_HOST=... DATABRICKS_TOKEN=... DATABRICKS_SQL_HTTP_PATH=...
cd dbt
dbt debug                 # connection check
dbt source freshness      # is silver up to date?
dbt build                 # run models + snapshots + tests in dependency order
dbt docs generate && dbt docs serve   # lineage graph in the browser
```

## Checkpoint questions
1. What does `is_incremental()` change between the first run and later runs of `fct_sales`?
2. `fct_sales` filters on `ingested_at > MAX(ingested_at)`. Which late-arriving rows could this miss, and how would you fix it? (Hint: a lookback window.)
3. Snapshot `check` strategy vs `timestamp` strategy: when would you use each?
4. Notebook 04 MERGE, pipeline AUTO CDC, dbt snapshot: when would you pick each?
