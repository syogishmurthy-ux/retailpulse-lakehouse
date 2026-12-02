"""
Stream POS sales into Kafka, like 25 tills sending events in real time.

Key = store_id, so all events from one store land in the same partition (ordered per store).
About 5% of events are sent late (event_time minutes in the past) to exercise watermarks.

    python local/scripts/pos_event_producer.py --events-per-second 50
"""

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))
from retailpulse.generator import RetailDataGenerator  # noqa: E402

TOPIC = "pos.sales"


def main(events_per_second: int):
    producer = Producer({"bootstrap.servers": "localhost:9092", "enable.idempotence": True, "linger.ms": 50})
    generator = RetailDataGenerator(seed=int(time.time()))
    generator.product_changes(datetime.now(timezone.utc), is_initial_load=True)
    print(f"Producing ~{events_per_second}/s to {TOPIC} (Ctrl+C to stop)")

    try:
        while True:
            now = datetime.now(timezone.utc)
            for sale_event in generator.sales_events(now, batch_number=1, event_count=events_per_second):
                # Real-time events: mostly "now", 5% arrive 1-15 minutes late
                late_by = timedelta(minutes=random.randint(1, 15)) if random.random() < 0.05 else timedelta(0)
                sale_event["event_time"] = (now - late_by).isoformat()
                producer.produce(TOPIC, key=sale_event["store_id"] or "UNKNOWN", value=json.dumps(sale_event))
            producer.poll(0)
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--events-per-second", type=int, default=50)
    main(parser.parse_args().events_per_second)
