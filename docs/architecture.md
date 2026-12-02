# RetailPulse: architecture

## 1. Context

| Item | Value |
|---|---|
| Business | 25-store retail chain, ~200 products, 15 suppliers |
| Consumers | Store ops (daily sales), procurement (supplier performance), replenishment (stockout risk) |
| Freshness target | Batch every run of the job (scheduled daily at 06:00 IST, paused by default); the pipeline version can run continuously |
| Platform | Databricks Free Edition (serverless), Unity Catalog, Delta Lake, GitHub Actions |

## 2. System diagram

```mermaid
flowchart TB
    subgraph SRC["Sources (simulated by generator.py)"]
        POS["POS tills<br/>sales_events"]
        SUPP["Supplier portal<br/>shipment_updates"]
        PIM["Product master<br/>product_changes (CDC)"]
        REF["stores, suppliers"]
    end

    subgraph UC["Unity Catalog: retailpulse_{env}"]
        subgraph L["landing (volume)"]
            RAW[("raw/&lt;entity&gt;/*.json")]
            CKP[("checkpoints/")]
        end
        subgraph B["bronze"]
            B1[("stores · suppliers · product_changes<br/>sales_events · shipment_updates")]
        end
        subgraph S["silver"]
            S1[("sales_events")]
            S2[("shipments_current")]
            S3[("product_history (SCD2)")]
            S4[("stores · suppliers")]
        end
        subgraph O["ops"]
            Q[("quarantine_sales_events")]
        end
        subgraph G["gold"]
            DIM[("dim_date · dim_store<br/>dim_supplier · dim_product")]
            FACT[("fact_sales")]
            BIZ[("daily_store_sales<br/>supplier_delivery_performance<br/>inventory_stockout_risk")]
        end
    end

    SRC -->|"02 generate"| RAW
    RAW -->|"03 Auto Loader<br/>availableNow"| B1
    B1 -->|"04 foreachBatch + MERGE"| S1 & S2 & S3 & S4
    B1 -->|"failed rules"| Q
    S1 & S2 & S3 & S4 -->|"05 CTE SQL"| DIM & FACT
    DIM & FACT --> BIZ
```

## 3. Layers and their contracts

| Layer | Contract | Write pattern | Can be rebuilt from |
|---|---|---|---|
| Landing | Files exactly as sources sent them | append files | the sources |
| Bronze | One row per source record, no cleaning, plus `_ingested_at`, `_source_file`, `_rescued_data` | streaming append (Auto Loader) | landing |
| Silver | Typed, validated, deduplicated, one row per business entity or version | MERGE (idempotent) | bronze |
| Ops | Rejected rows with the rule names they failed | append | bronze |
| Gold | Star schema + business tables, documented grain | full rebuild (`CREATE OR REPLACE`) | silver |

## 4. Two implementations of the same flow

| | Notebooks 01–05 (imperative) | `pipelines/retailpulse_pipeline.py` (declarative) |
|---|---|---|
| Purpose | Learn and show the mechanics | How you'd run it in production |
| Ingestion | Auto Loader + own checkpoints | Streaming tables (checkpoints managed) |
| Data quality | `split_valid_and_quarantined` → ops table | `@dp.expect_all_or_drop` (metrics in event log) |
| Dedup | insert-only MERGE on `sale_event_id` | watermark 3 days + `dropDuplicatesWithinWatermark` |
| SCD2 | staged-union MERGE | `create_auto_cdc_flow(stored_as_scd_type=2)` |
| Gold | CTE SQL, full rebuild | materialized views (incremental refresh where possible) |
| Output schema | `retailpulse_{env}.silver / gold` | `retailpulse_{env}.pipeline` |

## 5. Environments and deployment

```mermaid
flowchart LR
    DEV_BR["feature branch"] -->|"PR + CI<br/>(ruff, pytest, bundle validate)"| MAIN["main"]
    MAIN -->|"auto"| DEV["dev<br/>retailpulse_dev"]
    DEV -->|"approval"| SIT["SIT<br/>retailpulse_sit<br/>+ end-to-end job run"]
    SIT -->|"approval"| PRE["Pre-prod<br/>retailpulse_preprod"]
    PRE -->|"approval"| PROD["Prod<br/>retailpulse_prod"]
```

- **Isolation:** one catalog per environment inside one Free Edition workspace. In a company each environment would be a separate workspace.
- **Deployment unit:** the Asset Bundle (`databricks.yml` + `resources/`). The same commit is promoted; nothing is rebuilt per environment.
- **Approvals:** GitHub Environments with required reviewers on `sit`, `preprod`, `prod`.
- **Secrets:** `DATABRICKS_HOST`, `DATABRICKS_TOKEN` as GitHub repository secrets, never in code.

## 6. Orchestration (job `retailpulse-daily-{env}`)

`setup_catalog → generate_batch → bronze_ingest (1 retry) → silver_transform → gold_build`

Serverless compute, `max_concurrent_runs: 1` (prevents two runs from fighting over the same MERGE), and a failure email to the deployer.

## 7. Key design decisions

| # | Decision | Alternatives | Why |
|---|---|---|---|
| 1 | Medallion layers | Direct to gold | Replay from bronze after logic bugs; audit trail |
| 2 | Insert-only MERGE for sales | Plain append | POS retries and replays must not double-count revenue |
| 3 | "Newest `status_time` wins" for shipments | Last write wins | Updates arrive out of order |
| 4 | SCD Type 2 for products | SCD1 | Sales must join to the price valid at the time of sale |
| 5 | First product version stretched to 1900-01-01 | Drop or orphan early sales | Late sales before the first load still find a version; revenue reconciles |
| 6 | Pure functions in `src/` | Logic inside notebooks | Unit-testable on local Spark in CI |
| 7 | Liquid clustering (`CLUSTER BY`) | Hive partitioning, Z-order | No small-file problem at this size; keys can change later |
| 8 | Trunk-based Git + promote the artifact | Branch per environment | One version of the code; no drift between envs |
| 9 | Catalog per environment | Schema per environment | Grants and cleanup per environment are one statement |

## 8. Non-functional

| Concern | How it is handled |
|---|---|
| Idempotency | Every silver write is a MERGE keyed on the business key; checkpoints stop files being re-read |
| Late data | MERGE is order-independent; pipeline watermark 3 days |
| Schema drift | Auto Loader `addNewColumns` + one automatic restart; `_rescued_data` for type mismatches |
| Data quality | 4 rules on sales; rejects kept with reasons; silver-vs-gold revenue reconciliation in notebook 05 |
| Observability | Job failure emails, quarantine row counts, pipeline event log |
| Security | Unity Catalog grants (Level 3.6 adds row filters and column masks) |
| Cost | Serverless only, job schedule paused by default, 2X-Small SQL warehouse |

## 9. Known limits (backlog)

- Silver product SCD2 keeps only the latest change per product **per micro-batch**; the AUTO CDC version keeps every change.
- Gold is fully rebuilt each run; at scale it should be an incremental MERGE or materialized views.
- Stock on hand assumes 150 opening units (no opening-stock feed).
