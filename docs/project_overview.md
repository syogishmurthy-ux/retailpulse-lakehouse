# RetailPulse: project overview

## In one line
A production-style lakehouse for a retail chain that turns messy till, supplier and product data into trusted daily answers, built, tested and deployed the way product companies do it.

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
- **Built twice:** by hand (to understand) and declaratively (to run).
- **Tested:** transformation logic is in pure functions with unit tests that run in CI.
- **Deployed like production:** four environments, infrastructure as code, approval gates, the same artifact promoted.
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

## Status (Dec 2026)

| Milestone | Status |
|---|---|
| Repo, CI, 24 unit tests (+1 Beam test run separately) | ✅ |
| Core notebooks 01–05, Lakeflow pipeline, bundle + CD | ✅ written, ⏳ first run in Databricks |
| Performance, real-time, contracts, governance, features (06–10) | ✅ written, ⏳ first run |
| Kafka + Debezium, Airflow, dbt (parsed), Beam (tested locally) | ✅ |
| BigQuery and Snowflake SQL | ✅ written, ⏳ not yet executed |

Taking over the project? Start with [onboarding_and_ownership.md](onboarding_and_ownership.md).

## Learning plan
Dec 2 → 31, four self-paced levels: [course.md](course.md). Interview defence: [interview_prep.md](interview_prep.md).
