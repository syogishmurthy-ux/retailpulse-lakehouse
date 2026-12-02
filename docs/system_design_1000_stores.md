# System design: RetailPulse at 1,000 stores

Practice for the L4 data-engineering system design round. Talk through it in 35 minutes: requirements → estimates → design → deep dives → trade-offs.

## 1. Requirements
**Functional:** daily store revenue, supplier on-time rate, stockout risk, 5-minute live sales, demand features, ad-hoc analytics.
**Non-functional:** revenue correct to the paisa (no double counting), live tiles < 2 min old, daily tables ready by 06:00, PII protected, 3 years history, replayable.

## 2. Back-of-envelope estimates

| Item | Estimate |
|---|---|
| Stores × tills | 1,000 × 10 = 10,000 tills |
| Sales per day | 1,000 stores × 3,000 baskets × 4 lines = **12 M events/day** |
| Peak rate | 10× average at festival evenings ≈ 140 avg/s → **~1,500 events/s** |
| Event size | ~400 bytes JSON → ~5 GB/day raw, ~1 GB/day as Parquet/Delta |
| 3 years | ~1.1 TB compressed: modest; compute and freshness are the hard parts, not storage |
| Product changes | 50,000 SKUs × few changes/day: small, but must keep history (SCD2) |

## 3. Design

```mermaid
flowchart LR
    TILL[10k tills] -->|HTTPS| GW[Ingest API] --> K[(Kafka / Pub/Sub<br/>partitioned by store_id)]
    PG[(Product DB)] -->|Debezium CDC| K
    K -->|stream| BR[(Bronze<br/>append-only)]
    BR --> SL[(Silver<br/>MERGE on keys)]
    SL --> RT[(Live 5-min windows)] --> API[Serving: dashboard / API]
    SL --> CK{Contracts} --> GD[(Gold<br/>incremental)] --> BI[BI + features]
    K -.->|7-day retention = replay buffer| BR
```

- **Ingest:** tills post to a stateless API → Kafka (or Pub/Sub on GCP). Key = `store_id` keeps a store's events ordered; ~64 partitions handle 1,500/s with large headroom.
- **Bronze:** continuous streaming append (Lakeflow continuous / Dataflow). Partition or cluster by ingest date.
- **Silver:** streaming MERGE on `sale_event_id` (dedup), watermark 3 h for in-memory dedup state, MERGE handles anything later.
- **Live:** 5-minute windows from silver with allowed lateness; late events **update** the window (Beam accumulating panes or Spark update mode into a serving store).
- **Gold:** incremental (process only new silver rows via change data feed / dbt incremental), clustered by `sale_date, store_id`.
- **CDC:** Debezium → Kafka → AUTO CDC SCD2. LSN as sequence key.
- **Contracts:** between silver and gold; critical failures stop gold.

## 4. Deep dives the interviewer will push on

| Question | Answer |
|---|---|
| Exactly-once revenue? | at-least-once transport + idempotent MERGE on `sale_event_id` = effectively exactly-once |
| One mega-store has 10% of traffic (skew) | more partitions per hot key via salt in non-ordered stages; AQE skew join; pre-aggregate per till |
| Event arrives 2 days late | dedup state already expired, but MERGE on key still dedups; gold rebuilds affected days (per-day idempotent backfill) |
| Kafka down 30 minutes | tills buffer locally and retry (idempotent IDs); API returns 503 with backoff |
| Bug in silver logic found after a week | fix, then replay silver from bronze for the affected range; gold backfill per day |
| PII (loyalty phone) | tokenise at ingest; raw phone only in a restricted vault; gold never has PII |
| Cost | autoscaling streaming, clustered tables, materialized aggregates for dashboards, storage tiering after 90 days |
| Schema change from tills | schema registry with compatibility rules; contract versioning; additive changes only without a new version |

## 5. Trade-offs to say out loud
- **Streaming everywhere vs hybrid:** live tiles need streaming, but finance tables are fine as hourly incremental batch: cheaper and simpler to backfill.
- **Kafka vs Pub/Sub:** Pub/Sub is no-ops on GCP and autoscales; Kafka gives ordering per partition and long replay with more ops work.
- **Lakehouse vs warehouse:** Databricks for engineering-heavy pipelines and ML features; BigQuery/Snowflake for SQL-first analytics teams. Many companies run both.
- **AUTO CDC vs hand-written MERGE:** less code and handles ordering; less control over edge cases.

## 6. Practice prompts
1. Redesign for **10,000 stores** in 4 countries with data residency rules.
2. Add **real-time stockout alerts** (< 1 minute) to store managers' phones.
3. Finance needs **restatements**: a refund 30 days later changes last month's revenue. How do gold and reports handle it?
