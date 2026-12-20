# RetailPulse: project overview

## In one line
A learning project: a lakehouse for a made-up retail chain that turns messy till, supplier and product data into trusted daily answers.

## The problem
A 25-store chain gets data from three systems that don't agree with each other:
- **Tills** send every sale, but sometimes twice, sometimes days late, sometimes broken.
- **Suppliers** send shipment status updates out of order.
- **Head office** changes product prices, and old changes sometimes get resent.

Managers need three answers they can trust every morning:
1. How much did each store sell yesterday?
2. Which suppliers deliver late?
3. Which products are about to run out?

## The solution in four layers

| Layer | Simple picture | What happens |
|---|---|---|
| Landing | the loading dock | raw JSON files arrive in a Unity Catalog volume |
| Bronze | boxes as they came off the truck | Auto Loader copies every new file into tables, exactly once |
| Silver | checked and shelved | types fixed, bad rows quarantined, duplicates removed, history tracked |
| Gold | the shop window | star schema + three business tables |

Details: [architecture.md](architecture.md) · field by field: [data_mapping.md](data_mapping.md)

## Tech stack

| Area | Tools |
|---|---|
| Compute and storage | Databricks serverless, Delta Lake, Unity Catalog, volumes |
| Ingestion | Auto Loader (`cloudFiles`), Structured Streaming `availableNow` |
| Transformation | PySpark, Spark SQL (CTE style), MERGE, Lakeflow Declarative Pipelines, AUTO CDC |
| Quality | rule-based quarantine, pipeline expectations, reconciliation queries |
| Testing | pytest on local Spark, ruff |
| Deployment | Databricks Asset Bundles, GitHub Actions, GitHub Environments |
| Streaming and CDC | Kafka (Redpanda), Debezium, Spark windows + watermarks, Apache Beam on Dataflow, Pub/Sub |
| Orchestration | Databricks Workflows, Airflow (daily + backfill) |
| Modelling | Spark SQL, dbt (incremental, snapshots, tests) |
| Other warehouses | BigQuery (partition/cluster, cost lab), Snowflake (Streams, Tasks, Dynamic Tables) |
| Governance and ML | UC masks, row filters, tags, lineage; demand feature table with a baseline forecast |

## What makes it more than a tutorial project

- **Real data problems, on purpose:** duplicates, late events, out-of-order CDC, replays, schema drift, bad rows.
- **Written twice:** step by step and declaratively, to compare the two.
- **Tested:** unit tests plus an end-to-end run of the silver and gold notebooks, both in CI.
- **Set up for deployment:** four environments defined as code. Not deployed yet.
- **Reconciled:** gold revenue is checked against silver on every run.

## Repository map

| Path | Contents |
|---|---|
| `src/retailpulse/` | config, data generator, transforms |
| `notebooks/` | 01 setup · 02 generate · 03 bronze · 04 silver · 05 gold |
| `pipelines/` | Lakeflow version |
| `resources/`, `databricks.yml` | bundle: job, pipeline, 4 targets |
| `tests/` | unit tests |
| `.github/workflows/` | CI and CD |
| `docs/` | this overview, architecture, mapping, course, Git workflow, free stack, interview prep |

## Status

See the [status table in the README](../README.md#status-what-is-proven-and-what-is-not).

Taking over the project? Start with [onboarding_and_ownership.md](onboarding_and_ownership.md).

## Learning plan
Dec 2 → 31, four self-paced levels: [course.md](course.md). Interview defence: [interview_prep.md](interview_prep.md).
