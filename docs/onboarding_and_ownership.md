# Onboarding and ownership handover

For an engineer joining the project and taking ownership. Read it top to bottom on day 1; keep sections 6–8 open when on call.

---

## 1. What you are owning, in 5 lines
1. A lakehouse that turns POS sales, supplier shipment updates and product changes into trusted daily numbers for a 25-store retail chain.
2. Core runs on **Databricks** (Unity Catalog, Delta, serverless): bronze → silver → contracts → gold → governance → features.
3. It's deployed as code (**Asset Bundle**) through **Dev → SIT → Pre-prod → Prod** by GitHub Actions with approval gates.
4. The same model also exists on **dbt, BigQuery, Snowflake and Beam/Dataflow**, plus a local **Kafka + Debezium** CDC stack.
5. Consumers: store ops, procurement, replenishment, data science (features), analysts (dashboard).

Read next: [project_overview.md](project_overview.md) (10 min) → [architecture.md](architecture.md) (20 min) → [data_model.md](data_model.md) (15 min) → [data_mapping.md](data_mapping.md) (as reference).

## 2. Access checklist (day 1)

| Access | Why | How |
|---|---|---|
| GitHub repo (write) | PRs, reviews, Actions | repo owner adds you |
| GitHub Environments reviewer | approve SIT / Pre-prod / Prod | Settings → Environments → required reviewers |
| Databricks workspace | run notebooks, jobs, pipelines | workspace admin invites you |
| UC privileges on `retailpulse_*` | read/write tables | `retailpulse_admins` group |
| `pii_readers` group | only if you must see phone numbers | needs a written justification |
| Databricks token (personal) | CLI, bundle, Airflow, dbt | Settings → Developer → Access tokens |
| Optional: GCP project, Snowflake trial, Docker | other platforms | see [free_stack.md](free_stack.md) |

## 3. Set up your machine (day 1, ~30 min)

```bash
git clone https://github.com/syogishmurthy-ux/retailpulse-lakehouse && cd retailpulse-lakehouse
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt         # needs Java 17 for local Spark
pytest -q                                   # all green = your setup works
ruff check .

# Databricks CLI + bundle
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
databricks auth login --host <workspace-url>
databricks bundle validate --target dev
databricks bundle deploy --target dev       # your own copy of the job, prefixed with your name
databricks bundle run retailpulse_daily --target dev
```

## 4. Repository tour

| Path | What | Change it when |
|---|---|---|
| `src/retailpulse/` | config, generator, transforms, contracts, CDC mapping, CLI | logic changes (always with a test) |
| `notebooks/01–05` | setup → generate → bronze → silver → gold | pipeline steps change |
| `notebooks/06` | performance lab | measuring tuning ideas |
| `notebooks/07` | 5-minute windows | real-time requirements |
| `notebooks/08` | contract checks (circuit breaker) | new checks |
| `notebooks/09` | governance: masks, row filters, tags | access rules change |
| `notebooks/10` | demand features | data science asks for features |
| `contracts/*.yml` | data contracts | schema or rule changes (**tell consumers first**) |
| `pipelines/` | Lakeflow declarative version | migrating to declarative |
| `resources/`, `databricks.yml` | job, pipeline, environments | scheduling, tasks, targets |
| `.github/workflows/` | CI (every PR), CD (promotion) | delivery process |
| `dbt/` | gold as dbt models | dbt-based teams |
| `airflow/` | daily + backfill DAGs | external orchestration |
| `local/` | Docker: Postgres, Debezium, Redpanda; producers; bridge; local streaming | CDC / Kafka work |
| `bigquery/`, `snowflake/`, `beam/` | same model on other platforms | platform comparisons, migrations |
| `dashboards/` | dashboard queries | reporting changes |
| `docs/` | everything you're reading | keep it current with every PR |

## 5. How a change ships

1. Branch from `main`: `feature/...`, `fix/...`, `ci/...`, `docs/...` (see [git_workflow.md](git_workflow.md)).
2. Change code **and** tests **and** docs in the same PR.
3. CI must be green (ruff, pytest, bundle validate).
4. Review, merge, then start the `cd` workflow by hand from the Actions tab.
5. Approve SIT (the full job runs there), then Pre-prod, then Prod.
6. Never edit prod tables or jobs by hand. If you must hotfix, it still goes through a `fix/` PR.

## 6. Daily operations

| When | Check | Where |
|---|---|---|
| Morning | job `retailpulse-daily-prod` succeeded | Jobs & Pipelines → Runs |
| Morning | data-health tile all green | dashboard (query 5) or `ops.data_quality_results` |
| Morning | quarantine didn't spike | `SELECT DATE(quarantined_at), COUNT(*) FROM ops.quarantine_sales_events GROUP BY 1 ORDER BY 1 DESC` |
| Weekly | `OPTIMIZE` / table health on big tables | `DESCRIBE DETAIL` (`numFiles`, `sizeInBytes`) |
| Weekly | cost | Databricks usage page; Snowflake credits query in `04_time_travel_and_clone.sql` |
| Monthly | access review: who's in `pii_readers` and `ops.region_access` | Unity Catalog |

## 7. Runbook: when something breaks

| Symptom | Likely cause | What to do |
|---|---|---|
| `bronze_ingest` fails with an unknown-field error | new source column (schema drift) | the task retries once automatically; if it still fails, check the schema location in `checkpoints/<entity>_schema` and rerun |
| `validate_silver_contracts` fails | a critical contract check broke; **gold was intentionally not built** | read the failing rows in `ops.data_quality_results` for the latest `run_id`; fix the source or the code; rerun from that task (Repair run). Don't disable the check to get green |
| Freshness check fails | source stopped sending, or bronze/silver failed earlier | check landing folder for new files; check upstream task logs |
| Gold revenue ≠ silver revenue | overlapping product versions (SCD2 bug) or join change | `SELECT product_id, COUNT(*) FROM gold.dim_product WHERE is_current GROUP BY 1 HAVING COUNT(*) > 1` |
| Duplicate revenue suspected | MERGE replaced by append somewhere | check `silver.sales_events` for duplicate `sale_event_id`; the contract uniqueness check should also fail |
| Row filter missing on gold | gold rebuilt but `apply_governance` didn't run | rerun the `apply_governance` task |
| Need to reprocess a date range | logic fix or late source data | Airflow `retailpulse_backfill` with `{"start_date", "end_date"}` (idempotent per day) |
| Need to fully rebuild silver | logic bug in silver | drop the silver table and its checkpoint folder, rerun silver (bronze has everything) |
| Deploy blocked | approval pending or secrets expired | GitHub → Actions → the run → "Review deployments"; rotate `DATABRICKS_TOKEN` |
| Dataflow / Snowflake bill rising | streaming job or task left running | `gcloud dataflow jobs cancel`; `ALTER TASK ... SUSPEND`; `ALTER DYNAMIC TABLE ... SUSPEND` |

**Rerun safety:** every step is idempotent (MERGE on keys, checkpoints, per-day DELETE+INSERT). Rerunning a failed run is always safe.

## 8. Ownership checklist: you are accountable for

- [ ] Prod job success and data freshness by 06:30 IST
- [ ] Contracts stay true; consumers are told before any breaking change (new contract `version`)
- [ ] No PII outside bronze/silver; masks and row filters always applied
- [ ] Every change goes through PR + CI + approvals; docs updated in the same PR
- [ ] Tech debt list (architecture §9) reviewed monthly
- [ ] Costs within budget; trials and streaming jobs shut down when unused
- [ ] Tokens and secrets rotated; nothing secret in git

## 9. Known issues and tech debt
See [architecture.md §9](architecture.md#9-known-limits-tech-debt). Highest priority: incremental gold, calendar spine for features, and running the BigQuery and Snowflake SQL end to end.

## 10. Your first week

| Day | Goal | Done when |
|---|---|---|
| 1 | access + local setup | `pytest -q` green; bundle deployed to your dev |
| 2 | run the pipeline end to end in dev | notebooks 01–05 run; reconciliation `true` |
| 3 | break it on purpose | change a quantity to negative in landing → see quarantine; drop a column → see the contract fail |
| 4 | ship a small PR | e.g. add a contract rule; through CI and dev |
| 5 | walk the owner through the architecture from memory | you can answer [interview_prep.md](interview_prep.md) questions 1–8 |

## 11. Contacts

| Role | Who |
|---|---|
| Project owner / tech lead | Yogish S |
| Approvers for Prod | GitHub Environment `prod` reviewers |
| Data consumers | store ops, procurement, replenishment, data science |
