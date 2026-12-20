# The free stack

| Tool | Cost and limits | When to start | Used for |
|---|---|---|---|
| Databricks Free Edition | Free, no expiry. Serverless only, one 2X-Small SQL warehouse, one active pipeline per type, 5 concurrent job tasks, Python and SQL only | Now | Levels 1–3 |
| GitHub + Actions | Free for public repos | Now | Git flow, CI/CD |
| Snowflake trial | $400 credit or 30 days, whichever ends first; no card needed | Level 3 (~Dec 16) | Snowflake lessons |
| BigQuery Sandbox | Free, no card; storage and query quotas | Level 4 | BigQuery lessons |
| Google Cloud trial | $300 credit for 90 days; card needed for verification | Level 4 | Pub/Sub, Dataflow, GCS |
| Docker Desktop (personal use) | Free | Level 4 | Kafka (Redpanda), Postgres + Debezium, Airflow, dbt Core |

Rules:
- Start each trial **only when its level begins**, so it doesn't expire unused.
- Snowflake: use an X-Small warehouse with auto-suspend set to 60 seconds.
- GCP: set a **budget alert at $10** on day one, and delete Dataflow jobs after each lesson.
- Never commit a token. Secrets go in GitHub → Settings → Secrets.
