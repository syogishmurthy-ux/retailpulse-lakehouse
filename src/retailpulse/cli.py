"""
Generate RetailPulse batches as local JSON-lines files (for BigQuery, Snowflake, Kafka demos).

    python -m retailpulse.cli --batches 5 --output data/
Writes data/<entity>/<entity>_<timestamp>.json, the same layout as the Databricks landing volume.
"""

import argparse
import os
from datetime import timedelta

from retailpulse.generator import RetailDataGenerator, batch_file_name, generate_batch, to_json_lines, utc_now


def write_batches(batch_count: int, output_folder: str, seed: int = 42) -> dict[str, int]:
    generator = RetailDataGenerator(seed=seed)
    first_batch_time = utc_now() - timedelta(days=batch_count - 1)
    rows_written = {}
    # One batch per day, oldest first, so dates spread over the last N days
    for batch_number in range(1, batch_count + 1):
        batch_time = first_batch_time + timedelta(days=batch_number - 1)
        for entity, rows in generate_batch(generator, batch_time, batch_number).items():
            entity_folder = os.path.join(output_folder, entity)
            os.makedirs(entity_folder, exist_ok=True)
            with open(os.path.join(entity_folder, batch_file_name(entity, batch_time)), "w") as output_file:
                output_file.write(to_json_lines(rows))
            rows_written[entity] = rows_written.get(entity, 0) + len(rows)
    return rows_written


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batches", type=int, default=5)
    parser.add_argument("--output", default="data")
    arguments = parser.parse_args()
    for entity, row_count in write_batches(arguments.batches, arguments.output).items():
        print(f"{entity:18s} {row_count:7d} rows")
