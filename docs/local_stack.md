# Local stack: real CDC and real streaming on your laptop

Needs **Docker Desktop** (free for personal use) and Python 3.11+.

## What runs

```mermaid
flowchart LR
    SIM[simulate_product_changes.py] -->|INSERT/UPDATE/DELETE| PG[(Postgres<br/>products)]
    PG -->|write-ahead log| DBZ[Debezium<br/>Kafka Connect]
    DBZ -->|retailpulse.public.products| RP[(Redpanda<br/>Kafka API)]
    POS[pos_event_producer.py] -->|pos.sales| RP
    RP --> BR[kafka_to_landing.py] -->|files API| VOL[(Databricks volume<br/>landing/raw)]
    RP --> SSS[windowed_sales_stream.py<br/>local Spark]
```

## Lesson: CDC (change data capture)

**Simple picture:** every database keeps a diary of every change it makes (the write-ahead log, WAL) so it can recover after a crash. Debezium reads that diary and turns each entry into a message. You get every insert, update and delete, in order, without querying the table.

**Interview words:** log-based CDC vs query-based CDC (polling `updated_at`), initial snapshot (`op = r`), before/after images, `REPLICA IDENTITY FULL`, LSN as ordering key, tombstones, at-least-once delivery + idempotent sink.

## Run it

```bash
# 1. Start Postgres, Redpanda, Debezium, and the Redpanda console
docker compose -f local/docker-compose.yml up -d

# 2. Register the Debezium connector (this starts the initial snapshot of 200 products)
curl -X POST -H "Content-Type: application/json" --data @local/debezium/products-connector.json http://localhost:8083/connectors

# 3. Look at the messages: open http://localhost:8080 → Topics → retailpulse.public.products

# 4. Make changes in Postgres
pip install -r local/requirements.txt
python local/scripts/simulate_product_changes.py --rounds 10

# 5. Ship the changes into Databricks
export DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
export DATABRICKS_TOKEN=<token>
python local/scripts/kafka_to_landing.py --catalog retailpulse_dev

# 6. In Databricks run notebooks 03 and 04: the changes flow into silver.product_history
```

## Checkpoint questions
1. Why is log-based CDC better than `SELECT * WHERE updated_at > last_run`? Name two things polling misses.
2. Why does the bridge commit Kafka offsets only **after** the upload?
3. What does Debezium send for a DELETE, and what is the tombstone that follows it for?
4. Debezium LSNs and the generator's sequence numbers both feed `product_changes`. What would go wrong if the generator and Debezium both ran in the same environment?
