# The RetailPulse course: Dec 2 → Dec 31

Self-paced. Every lesson has the same four parts:
1. **Simple picture**: explained like you're 10
2. **Interview words**: how a Google or product-company interviewer says it
3. **Do**: what you run or type
4. **Checkpoint**: you answer out loud or in chat. **No moving on until you can.**

Target pace: about 1.5 h on weekday evenings, 4 h on weekend days. If you miss a day, continue from the next unticked box; don't restart.

---

## Level 1: Foundations and Bronze (Dec 2–8)

### 1.1 The big picture
- **Simple:** bronze = boxes as they came off the truck, silver = checked and shelved, gold = the shop window.
- **Interview:** medallion architecture; separation of raw, conformed and serving layers; replayability.
- **Checkpoint:** why keep raw data? What's the difference between a duplicate and a new version?

### 1.2 Unity Catalog
- **Simple:** catalog = building, schema = floor, table = room, volume = loading dock for files.
- **Interview:** three-level namespace, managed vs external tables, volumes, grants inherit downwards, lineage is captured automatically.
- **Do:** run `01_setup_catalog`.
- **Checkpoint:** managed vs external table: who deletes the files on `DROP TABLE`?

### 1.3 How Spark actually runs your code
- **Simple:** the driver is the chef reading the recipe; executors are the cooks. Nothing gets cooked until someone orders food (an **action**).
- **Interview:** lazy evaluation, transformations vs actions, narrow vs wide transformations, shuffle, stages, tasks, partitions, the Catalyst optimizer, Photon.
- **Do:** run `spark.table("retailpulse_dev.silver.sales_events").groupBy("store_id").count().explain(True)` and find the `Exchange` (that's the shuffle).
- **Checkpoint:** why is `groupBy` expensive and `filter` cheap?

### 1.4 Delta Lake
- **Simple:** Parquet files plus a diary (`_delta_log`) of every change, so you can undo and time-travel.
- **Interview:** ACID on object storage, transaction log, optimistic concurrency, time travel, `VACUUM`, deletion vectors, liquid clustering vs partitioning vs Z-order.
- **Do:** `DESCRIBE HISTORY retailpulse_dev.silver.sales_events;` then `SELECT COUNT(*) FROM ... VERSION AS OF 1;`
- **Checkpoint:** two jobs write the same table at once. What happens?

### 1.5 Data generator and Auto Loader
- **Simple:** Auto Loader is a guard at the dock with a notebook (checkpoint), so no box is unpacked twice.
- **Interview:** incremental ingestion, exactly-once via checkpoint, schema inference and evolution, `_rescued_data`, `availableNow` trigger, directory listing vs file notification.
- **Do:** run 02 four times, then 03. Open the bronze table and find `promo_code` appearing.
- **Checkpoint:** questions at the bottom of notebook 03.

---

## Level 2: Silver, Gold and the declarative pipeline (Dec 9–15)

### 2.1 Data quality and quarantine
- **Simple:** broken items go to a returns bin with a note saying what's wrong. We don't silently throw them away.
- **Interview:** validation rules, quarantine pattern, expectations (`warn` / `drop` / `fail`), data contracts.
- **Do:** read `split_valid_and_quarantined` in `transforms.py` and its test. Query `ops.quarantine_sales_events`.

### 2.2 Idempotency and MERGE
- **Simple:** pressing the lift button five times still calls one lift.
- **Interview:** idempotent writes, insert-only MERGE, `foreachBatch`, at-least-once delivery + idempotent sink = effectively exactly-once.
- **Checkpoint:** what breaks if silver sales used plain `append`?

### 2.3 CDC, SCD Type 1 and Type 2
- **Simple:** Type 1 = overwrite the label. Type 2 = keep every old label, with the dates it was on the shelf.
- **Interview:** CDC feeds, sequence columns, out-of-order events, the staged-union MERGE, AUTO CDC.
- **Do:** after a few batches, query one product's history: `SELECT * FROM silver.product_history WHERE product_id = 'P0010' ORDER BY sequence_number;`
- **Checkpoint:** questions at the bottom of notebook 04.

### 2.4 Streaming concepts
- **Simple:** a watermark is "I'll wait up to 3 days for latecomers, then close the door".
- **Interview:** event time vs processing time, watermarks, stateful operations, state store growth, triggers, checkpoints, backfills.
- **Checkpoint:** what happens to state if you use `dropDuplicates` on a stream with no watermark?

### 2.5 Dimensional modelling
- **Simple:** one big list of events in the middle (fact), little lookup cards around it (dimensions).
- **Interview:** star vs snowflake schema, grain, surrogate keys, conformed dimensions, point-in-time joins, additive vs semi-additive measures.
- **Do:** run 05. Check that the last cell says `revenue_matches = true`.
- **Checkpoint:** what is the grain of `fact_sales`? Of `inventory_stockout_risk`?

### 2.6 Lakeflow Declarative Pipelines
- **Simple:** you write what the tables should be; Databricks figures out the order and the plumbing.
- **Interview:** streaming tables vs materialized views, expectations, AUTO CDC, event log, lineage, triggered vs continuous.
- **Do:** Jobs & Pipelines → Create ETL pipeline → point at `pipelines/retailpulse_pipeline.py`, catalog `retailpulse_dev`, schema `pipeline`, configuration `retailpulse.landing_path = /Volumes/retailpulse_dev/landing/raw`.
- **Checkpoint:** name three things the pipeline does for you that notebook 04 does by hand.

---

## Level 3: Production engineering (Dec 16–22)

| Lesson | Simple picture | What you must be able to explain |
|---|---|---|
| 3.1 Jobs and orchestration | a to-do list where each task waits for the one before | task DAGs, retries, parameters, schedules, repair runs, Airflow vs Workflows |
| 3.2 Asset Bundles | the whole setup written down, so anyone can rebuild it | infra as code, targets, variables, `deploy` vs `run` |
| 3.3 CI/CD | a robot that checks every change before it goes in | `ci.yml`, `cd.yml`, environments, approvals, promote-the-same-artifact |
| 3.4 Testing | test the recipe, not the kitchen | unit vs integration vs data tests, pure functions, local Spark |
| 3.5 Performance | stop one cook doing all the work | skew, salting, broadcast joins, AQE, small-file problem, liquid clustering, `OPTIMIZE` |
| 3.6 Governance | keys to rooms, and blurred faces for people who shouldn't see them | grants, row filters, column masks, lineage, PII |
| 3.7 Cost | pay only for the cooks you actually use | serverless vs classic compute, warehouse sizing, auto-stop, photon, observability |
| 3.8 Snowflake (start the trial here) | same shop, different building | warehouses, micro-partitions, Streams + Tasks, Dynamic Tables, Time Travel, zero-copy clone |

Code: 3.5 → `notebooks/06`, 3.6 → `notebooks/09`, 3.8 → `snowflake/`, data contracts → `notebooks/08`.

---

## Level 4: The Google stack and interview readiness (Dec 23–31)

| Lesson | What you build | Why Google cares |
|---|---|---|
| 4.1 BigQuery (sandbox, free) | load gold tables, partition + cluster them, compare bytes scanned | it's Google's warehouse; cost = bytes scanned |
| 4.2 Pub/Sub + Dataflow ($300 trial) | stream sales events with Apache Beam | Beam is Google's streaming model: windows, triggers, watermarks |
| 4.3 Kafka + Debezium (Docker) | real CDC from Postgres into Kafka | how CDC actually works under AUTO CDC |
| 4.4 Airflow + dbt (Docker) | orchestrate + model the same gold layer | the most common stack outside Databricks |
| 4.5 System design | whiteboard RetailPulse at 100× scale | the L4 DE design round |
| 4.6 Defend the project | answer `interview_prep.md` without notes | the "tell me about a project" round |

Code: 4.1 → `bigquery/`, 4.2 → `beam/`, 4.3 → `local/`, 4.4 → `airflow/` + `dbt/`, 4.5 → `docs/system_design_1000_stores.md`. Bonus: real-time windows (`notebooks/07`) and ML features (`notebooks/10`).

---

## Gaps product companies test, and where this course covers them

| Gap | Covered in |
|---|---|
| Explaining *why*, not just *what* | every checkpoint |
| Idempotency and exactly-once | 2.2 |
| Late and out-of-order data | 2.3, 2.4 |
| Data modelling from scratch | 2.5 |
| Testing data code | 3.4 |
| CI/CD and environments | 3.2, 3.3 |
| Performance tuning with evidence | 3.5 |
| Cost awareness | 3.7, 4.1 |
| Streaming theory (Beam model) | 2.4, 4.2 |
| System design at scale | 4.5 |
| SQL + Python DSA under time pressure | Mission Google daily practice (alongside this) |
