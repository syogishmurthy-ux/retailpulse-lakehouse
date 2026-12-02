# RetailPulse: a retail and supply-chain lakehouse

An end-to-end data platform for a 25-store retail chain, built on **Databricks (Free Edition)** with
**Unity Catalog, Auto Loader, Delta Lake, Lakeflow Declarative Pipelines, Asset Bundles and GitHub Actions**.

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

The same flow exists twice, on purpose:

- **Notebooks 01–05**: built by hand (MERGE, checkpoints, SCD2 SQL), so you understand the mechanics.
- **`pipelines/retailpulse_pipeline.py`**: the declarative Lakeflow version (expectations, AUTO CDC, materialized views), which is how you'd run it in production.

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
.github/workflows/    ci.yml (every PR), cd.yml (Dev → SIT → Pre-prod → Prod with approvals)
docs/                 the course, the Git workflow, interview prep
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

## Assumptions

- Every store starts with 150 units of every product (we have no opening-stock feed).
- Environments share one Free Edition workspace and are separated by catalog (`retailpulse_dev`, `_sit`, `_preprod`, `_prod`). In a company each would be its own workspace.

## Roadmap

- [x] Bronze / Silver / Gold with notebooks
- [x] Lakeflow pipeline with expectations and AUTO CDC
- [x] CI (tests on every PR) and CD (4 environments with approvals)
- [ ] Performance lab: skew, salting, broadcast joins, AQE, liquid clustering
- [ ] Governance: grants, row filters, column masks, lineage
- [ ] Snowflake: same gold model with Streams, Tasks, Dynamic Tables
- [ ] BigQuery + Pub/Sub + Dataflow (Apache Beam)
- [ ] Local stack: Kafka (Redpanda), Debezium CDC from Postgres, Airflow, dbt
