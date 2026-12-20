"""
Bridge: Kafka (on your laptop) -> Databricks landing volume (in the cloud).

Free Edition cannot reach a Kafka broker on your laptop, so this consumer reads
Debezium events, converts them to product_changes rows, and uploads one JSON-lines
file per micro-batch into /Volumes/<catalog>/landing/raw/product_changes/.
From there Auto Loader (notebook 03) and the SCD2 MERGE (notebook 04) take over unchanged.

Offsets are committed only AFTER the upload succeeds: at-least-once delivery.
Duplicates are harmless because silver deduplicates on (product_id, sequence_number).

    export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com
    export DATABRICKS_TOKEN=<personal access token>
    python local/scripts/kafka_to_landing.py --catalog retailpulse_dev
"""

import argparse
import io
import json
import os
import sys
from datetime import datetime, timezone

from confluent_kafka import Consumer
from databricks.sdk import WorkspaceClient

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))
from retailpulse.cdc import debezium_event_to_product_change  # noqa: E402

TOPIC = "retailpulse.public.products"


def main(catalog: str, batch_size: int, idle_seconds: float):
    workspace = WorkspaceClient()
    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": "retailpulse-landing-bridge",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    landing_folder = f"/Volumes/{catalog}/landing/raw/product_changes"
    print(f"Consuming {TOPIC} -> {landing_folder} (Ctrl+C to stop)")

    try:
        while True:
            # Collect up to batch_size messages, or whatever arrived within idle_seconds
            messages = consumer.consume(num_messages=batch_size, timeout=idle_seconds)
            change_rows = []
            for message in messages:
                if message.error():
                    raise RuntimeError(message.error())
                event = json.loads(message.value()) if message.value() else None
                change_row = debezium_event_to_product_change(event)
                if change_row:
                    change_rows.append(change_row)
            if not change_rows:
                continue

            # Upload one file per batch, then commit offsets (at-least-once)
            file_name = f"debezium_products_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')}.json"
            payload = "\n".join(json.dumps(row) for row in change_rows).encode()
            workspace.files.upload(f"{landing_folder}/{file_name}", io.BytesIO(payload), overwrite=False)
            consumer.commit(asynchronous=False)
            print(f"uploaded {len(change_rows):4d} changes -> {file_name}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="retailpulse_dev")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--idle-seconds", type=float, default=5)
    arguments = parser.parse_args()
    main(arguments.catalog, arguments.batch_size, arguments.idle_seconds)
