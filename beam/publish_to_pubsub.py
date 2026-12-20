"""
Publish POS sales to Pub/Sub, like tills sending events to Google Cloud.

    gcloud pubsub topics create pos-sales
    gcloud pubsub subscriptions create pos-sales-dataflow --topic pos-sales
    python beam/publish_to_pubsub.py --project <PROJECT> --events-per-second 20
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

from google.cloud import pubsub_v1

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from retailpulse.generator import RetailDataGenerator  # noqa: E402


def main(project: str, topic: str, events_per_second: int):
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project, topic)
    generator = RetailDataGenerator(seed=int(time.time()))
    generator.product_changes(datetime.now(timezone.utc), is_initial_load=True)
    print(f"Publishing ~{events_per_second}/s to {topic_path} (Ctrl+C to stop)")
    try:
        while True:
            now = datetime.now(timezone.utc)
            for sale_event in generator.sales_events(now, batch_number=1, event_count=events_per_second):
                sale_event["event_time"] = now.isoformat()
                # store_id travels as a message attribute (metadata); subscribers can filter on it
                publisher.publish(topic_path, json.dumps(sale_event).encode("utf-8"), store_id=sale_event["store_id"] or "UNKNOWN")
            time.sleep(1)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--topic", default="pos-sales")
    parser.add_argument("--events-per-second", type=int, default=20)
    arguments = parser.parse_args()
    main(arguments.project, arguments.topic, arguments.events_per_second)
