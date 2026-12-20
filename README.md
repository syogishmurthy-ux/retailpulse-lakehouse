# RetailPulse: a retail and supply-chain lakehouse

[![ci](https://github.com/syogishmurthy-ux/retailpulse-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/syogishmurthy-ux/retailpulse-lakehouse/actions/workflows/ci.yml)

A learning project: a data platform for a made-up 25-store retail chain, designed for **Databricks** with PySpark, Delta Lake and SQL.
All data is simulated. The [status table](#status-what-is-proven-and-what-is-not) says what has been run and what has only been written.

It answers three business questions:

| Question | Gold table |
|---|---|
| How much did each store sell each day? | `gold.daily_store_sales` |
| Which suppliers deliver late? | `gold.supplier_delivery_performance` |
| Which products will run out in the next few days? | `gold.inventory_stockout_risk` |

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Source systems (simulated)"]
        POS[POS tills<br/>sales events]
        SUP[Supplier portal<br/>shipment updates]
        PIM[Product master<br/>CDC feed]
        REF[Stores & suppliers]
    end
    subgraph Landing["UC Volume /landing/raw"]
        JSON[(JSON files)]
    end
    subgraph Bronze
        B[(raw tables<br/>+ audit columns)]
    end
    subgraph Silver
        S1[(sales_events<br/>dedup, insert-only MERGE)]
        S2[(shipments_current<br/>SCD1, newest wins)]
        S3[(product_history<br/>SCD2)]
        Q[(ops.quarantine)]
    end
    subgraph Gold["Gold (star schema)"]
        F[(fact_sales)]
        D[(dim_product / store / supplier / date)]
        A[(business tables)]
    end
    POS & SUP & PIM & REF --> JSON -->|Auto Loader| B
    B --> S1 & S2 & S3
    B -->|failed rules| Q
    S1 & S2 & S3 --> F & D --> A
```

The same flow is written twice, to compare the two styles:

- **Notebooks 01–05**: step by step (MERGE, checkpoints, SCD2 SQL), so every mechanism is visible.
- **`pipelines/retailpulse_pipeline.py`**: the declarative Lakeflow version (expectations, AUTO CDC, materialized views).

## Reconciliation: do two copies really match?

`src/retailpulse/reconcile.py` joins two copies of a table on the business key, compares every field and gives each key one label:
matched, mismatched, missing on one side, or duplicated.

In the [sample report](docs/sample_reconciliation_report.md), both sides have 5,000 rows, yet 190 keys have a problem.
A test plants those faults and checks that every one is found.

## Messy data, on purpose

The generator injects the problems real sources have. Each one is handled somewhere in the code:

| Problem | Where it is handled |
|---|---|
| Duplicate POS events (~2%) | insert-only MERGE on `sale_event_id` (04) / `dropDuplicatesWithinWatermark` (pipeline) |
| Late events (up to 48 h) | MERGE is order-independent; watermark of 3 days in the pipeline |
| Bad rows (quantity ≤ 0, missing store) | quarantine table with failed rule names / expectations |
| Out-of-order shipment statuses | "newest status_time wins" MERGE condition / AUTO CDC `sequence_by` |
| Replayed CDC events | dedup on `(product_id, sequence_number)` before SCD2 |
| New column `promo_code` from batch 4 | Auto Loader `addNewColumns` schema evolution |

## Repository map

```
src/retailpulse/      pure Python: config, data generator, DataFrame transforms (unit-tested)
notebooks/            01 setup → 02 generate → 03 bronze → 04 silver → 05 gold
pipelines/            Lakeflow Declarative Pipeline version
resources/            job + pipeline definitions for the Asset Bundle
databricks.yml        bundle with dev / sit / preprod / prod targets
tests/                pytest on a local Spark session
scripts/              end-to-end local run, sample reconciliation report
.github/workflows/    ci.yml (every PR), cd.yml (Dev → SIT → Pre-prod → Prod, manual start)
docs/                 design docs and learning notes
```

## Run it

**Option A: by hand in the workspace (start here)**
1. Databricks Free Edition → Workspace → **Create → Git folder** → paste this repo URL.
2. Open `notebooks/01_setup_catalog.py` → run with `environment = dev`.
3. Run 02 three or four times (more batches = more history), then 03, 04, 05.

**Option B: as code with the Asset Bundle**
```bash
pip install databricks-cli   # or: brew install databricks
databricks auth login --host <your-workspace-url>
databricks bundle deploy --target dev
databricks bundle run retailpulse_daily --target dev
```

**Tests on your laptop** (needs Java 17)
```bash
pip install -r requirements-dev.txt
pytest -q
```

**The whole pipeline on your laptop** (needs Java 17)
```bash
pip install -r requirements-dev.txt -r requirements-integration.txt
python scripts/run_pipeline_locally.py
```

## Assumptions

- Every store starts with 150 units of every product (we have no opening-stock feed).
- Environments share one Free Edition workspace and are separated by catalog (`retailpulse_dev`, `_sit`, `_preprod`, `_prod`). In a company each would be its own workspace.

## Status: what is proven and what is not

| Part | Status |
|---|---|
| Silver and gold notebooks (04, 05), contract checks (08) | Run end to end in CI on every pull request, on local Spark with Delta Lake |
| Transforms, generator, contracts, reconciliation | Unit-tested in CI |
| Beam pipeline | Has its own test, not part of CI |
| Auto Loader ingestion, Lakeflow pipeline, performance lab, governance, features | Written, not yet run on Databricks |
| Kafka + Debezium, Airflow, dbt | Written, not yet run end to end |
| BigQuery and Snowflake SQL | Written, not yet run |
| Deployment (Asset Bundle, `cd.yml`) | Written, started by hand only, not yet deployed |

The CI run (`scripts/run_pipeline_locally.py`) feeds five daily batches through the real notebooks. It then compares the results with
answers worked out separately from the raw files, and replays a file to prove revenue does not change.

**What the first end-to-end run caught:** an unquoted `decimal(10,2)` in a YAML contract was cut off at the comma, so the quality gate
failed correct data. Unit tests had not noticed, because they used a contract written in Python.

## Next

- [ ] First full run on Databricks, with measured numbers from the performance lab
- [ ] Run the BigQuery and Snowflake SQL in trial accounts
- [ ] Incremental gold, and a calendar spine for the features (see [architecture](docs/architecture.md), section 9)

## Documentation

| Doc | For |
|---|---|
| [docs/project_overview.md](docs/project_overview.md) | the whole project on one page |
| [docs/architecture.md](docs/architecture.md) | system design, decisions, tech debt |
| [docs/data_model.md](docs/data_model.md) | ER diagrams: gold star schema, silver entities, serving tables |
| [docs/data_mapping.md](docs/data_mapping.md) | field-by-field source → gold mapping |
| [docs/onboarding_and_ownership.md](docs/onboarding_and_ownership.md) | a new engineer taking over: setup, runbook, ownership |
| [docs/course.md](docs/course.md) | the Dec 2026 learning plan |
| [docs/git_workflow.md](docs/git_workflow.md) | branches, PRs, CI/CD, approvals |
| [docs/system_design_1000_stores.md](docs/system_design_1000_stores.md) | scaling the design to 1,000 stores |
| [docs/interview_prep.md](docs/interview_prep.md) | self-test questions |
| [docs/local_stack.md](docs/local_stack.md), [docs/airflow.md](docs/airflow.md), `dbt/`, `bigquery/`, `snowflake/`, `beam/` READMEs | per-module lessons |
