# RetailPulse: architecture (v2)

## 1. Context

| Item | Value |
|---|---|
| Business | 25-store retail chain, ~200 products, 15 suppliers |
| Consumers | store ops (daily sales), procurement (supplier performance), replenishment (stockout risk), data science (demand features), analysts (dashboard) |
| Core platform | Databricks Free Edition (serverless), Unity Catalog, Delta Lake |
| Also implemented on | BigQuery, Snowflake, Apache Beam / Dataflow, dbt |
| Freshness | batch job daily 06:00 IST (paused by default); 5-minute windows for near-real-time |

## 2. End-to-end system

```mermaid
flowchart LR
    subgraph SOURCES["Sources"]
        GEN["generator.py<br/>(simulated POS, suppliers, product CDC)"]
        PG[("Postgres<br/>products")]
        POSK["pos_event_producer.py"]
    end

    subgraph STREAM["Streaming layer (local Docker)"]
        DBZ["Debezium"]
        KAFKA[("Redpanda / Kafka<br/>retailpulse.public.products<br/>pos.sales")]
        BRIDGE["kafka_to_landing.py"]
        LSPARK["local Spark<br/>windowed_sales_stream.py"]
    end

    subgraph DBX["Databricks · Unity Catalog · retailpulse_{env}"]
        LAND[("landing volume")]
        BRZ[("bronze")]
        SLV[("silver")]
        CHK{"contracts<br/>circuit breaker"}
        GLD[("gold: star schema<br/>+ business tables")]
        RT[("gold.sales_5min_by_store")]
        FEAT[("gold.demand_features")]
        GOV["governance:<br/>mask · row filter · tags"]
        OPS[("ops: quarantine,<br/>data_quality_results,<br/>performance_results")]
        DBT[("dbt_staging / dbt_gold<br/>/ dbt_snapshots")]
        PIPE[("pipeline schema<br/>Lakeflow version")]
        DASH["AI/BI dashboard"]
    end

    subgraph OTHER["Other platforms (same model)"]
        BQ[("BigQuery")]
        SF[("Snowflake")]
        BEAM["Beam on Dataflow<br/>Pub/Sub → BigQuery"]
    end

    AF["Airflow<br/>daily + backfill DAGs"]

    GEN --> LAND
    PG --> DBZ --> KAFKA --> BRIDGE --> LAND
    POSK --> KAFKA --> LSPARK
    LAND -->|Auto Loader| BRZ --> SLV --> CHK --> GLD
    BRZ --> OPS
    SLV --> RT
    GLD --> FEAT
    GLD --> GOV
    SLV --> DBT
    LAND --> PIPE
    GLD & OPS --> DASH
    GEN -.->|cli.py files| BQ & SF
    GEN -.->|publish_to_pubsub.py| BEAM --> BQ
    AF -->|triggers job, runs checks, backfills| DBX
```

## 3. Layers and contracts

Table-level ER diagrams: [data_model.md](data_model.md). Field-level rules: [data_mapping.md](data_mapping.md).


| Layer | Contract | Write pattern | Rebuilt from |
|---|---|---|---|
| Landing | files exactly as sent (generator or Debezium bridge) | append files | sources |
| Bronze | one row per source record + `_ingested_at`, `_source_file`, `_rescued_data` | Auto Loader append | landing |
| Silver | typed, validated, deduplicated, one row per entity / version; contract in `contracts/` | MERGE (idempotent, schema evolution) | bronze |
| Ops | rejects, check results, perf numbers | append | n/a (audit) |
| Gold | star schema + business tables; documented grain; no PII | full rebuild; real-time windows append | silver |
| Features | store × product × day, primary key, point-in-time safe | overwrite | gold |

## 4. Job DAG (`retailpulse-daily-{env}`)

```mermaid
flowchart LR
    A[setup_catalog] --> B[generate_batch] --> C[bronze_ingest<br/>1 retry] --> D[silver_transform] --> E{validate_silver_contracts}
    E -->|critical failure: job stops| X((stop))
    E --> F[gold_build] --> G[apply_governance]
    F --> H[build_demand_features]
```

Not in the job (run on demand): `06_performance_lab`, `07_realtime_windows`, the Lakeflow pipeline, dbt.

## 5. Implementations of the same logic

| Logic | Notebooks | Lakeflow | dbt | BigQuery | Snowflake | Beam |
|---|---|---|---|---|---|---|
| Dedup sales | insert-only MERGE | watermark + `dropDuplicatesWithinWatermark` | incremental merge on key | `SELECT DISTINCT` | Stream + MERGE | `DeduplicatePerKey` |
| Product SCD2 | staged-union MERGE | AUTO CDC type 2 | snapshot (check) | self-join | dynamic table self-join | n/a |
| Shipments latest | MERGE newest wins | AUTO CDC type 1 | n/a | MAX + join | n/a | n/a |
| Data quality | quarantine + contracts | expectations | tests + freshness | WHERE filters | WHERE filters | FlatMap filter |
| 5-min windows | notebook 07 (append) | n/a | n/a | n/a | n/a | fixed windows + late triggers |

## 6. Environments and delivery

```mermaid
flowchart LR
    BR["feature branch"] -->|"PR: ruff + pytest + bundle validate"| MAIN["main"]
    MAIN -->|manual start| DEV["dev"] -->|approval| SIT["SIT + full job run"] -->|approval| PRE["Pre-prod"] -->|approval| PROD["Prod"]
```

- One catalog per environment (`retailpulse_dev / _sit / _preprod / _prod`) in one Free Edition workspace.
- Asset Bundle (`databricks.yml`, `resources/`) is the deployment unit; the same commit is promoted.
- GitHub Environments hold the approval gates; `DATABRICKS_HOST` / `DATABRICKS_TOKEN` are repository secrets.

## 7. Key design decisions

| # | Decision | Why |
|---|---|---|
| 1 | Medallion layers | replay from bronze after logic bugs; audit trail |
| 2 | Insert-only MERGE for sales | POS retries must not double-count revenue |
| 3 | Newest `status_time` wins for shipments | updates arrive out of order |
| 4 | SCD2 products + point-in-time fact join | revenue at the price valid at the time of sale |
| 5 | Contracts between silver and gold (circuit breaker) | bad data stops before consumers see it |
| 6 | PII only in bronze/silver, masked; never in gold | data minimisation beats masking |
| 7 | Governance re-applied after every gold build | `CREATE OR REPLACE` drops row filters |
| 8 | Pure functions in `src/`, tested in CI | logic testable without Databricks |
| 9 | Liquid clustering | no small-file problem, keys can change |
| 10 | Log-based CDC (Debezium) over polling | catches deletes and every intermediate change |
| 11 | At-least-once bridge + idempotent sink | simpler than exactly-once, same result |
| 12 | Trunk-based Git, promote the artifact | no environment drift |

## 8. Non-functional

| Concern | Handling |
|---|---|
| Idempotency | MERGE on business keys, Auto Loader checkpoints, `COPY INTO` load history, per-day DELETE+INSERT backfills |
| Late / out-of-order data | order-independent MERGE, sequence numbers, watermarks (Spark), allowed lateness (Beam) |
| Schema drift | Auto Loader `addNewColumns`, `MERGE WITH SCHEMA EVOLUTION`, BigQuery `ALLOW_FIELD_ADDITION`, VARIANT in Snowflake |
| Quality | quarantine, contracts (schema, nulls, uniqueness, rules, freshness, volume), reconciliation checks, dbt tests |
| Observability | `ops.data_quality_results`, quarantine counts, job failure emails, Airflow failure callback, dashboard data-health tile |
| Security | UC grants, column mask, region row filter, PII tags, lineage |
| Performance | measured lab (skew, salting, broadcast, compaction, clustering) |
| Cost | serverless, paused schedules, XSMALL Snowflake with auto-suspend, BigQuery dry runs, Dataflow cancel step |

## 9. Known limits (tech debt)

| Limit | Impact | Fix |
|---|---|---|
| Notebook SCD2 keeps the latest change per product per micro-batch | intermediate same-batch versions lost | use AUTO CDC version, or order within batch |
| Gold fully rebuilt each run | slow at scale | incremental MERGE / materialized views (dbt `fct_sales` already incremental) |
| Opening stock fixed at 150 | stock numbers are indicative | add an inventory snapshot feed |
| `lag()` features count rows not days | wrong lags on zero-sale days | calendar spine |
| Generator and Debezium both write `product_changes` | sequence clash if both used in one env | use one source per environment |
| BigQuery and Snowflake SQL not yet executed | possible dialect fixes | run in trials, fix via `fix/` PRs |
