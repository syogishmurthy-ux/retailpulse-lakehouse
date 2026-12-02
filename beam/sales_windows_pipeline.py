"""
Apache Beam pipeline: revenue per store per 5-minute window, from Pub/Sub to BigQuery.

Same question as notebook 07 (Spark), written in the Beam model that Google Dataflow runs.

Local, from a file (free):
    python beam/sales_windows_pipeline.py --input_file data/sales_events/*.json --output_file /tmp/store_windows

Dataflow, streaming from Pub/Sub into BigQuery:
    python beam/sales_windows_pipeline.py --streaming \
        --input_subscription projects/<PROJECT>/subscriptions/pos-sales-dataflow \
        --output_table <PROJECT>:retailpulse_gold.sales_5min_by_store \
        --runner DataflowRunner --project <PROJECT> --region asia-south1 \
        --temp_location gs://<BUCKET>/tmp
"""

import argparse
import json
from datetime import datetime

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import trigger, window
from apache_beam.transforms.deduplicate import DeduplicatePerKey
from apache_beam.utils.timestamp import Duration

WINDOW_SECONDS = 5 * 60
ALLOWED_LATENESS_SECONDS = 10 * 60


# Parse one JSON message; drop rows that break the same quality rules as silver
def parse_and_validate(raw_message):
    sale = json.loads(raw_message)
    if not sale.get("store_id") or not sale.get("product_id"):
        return []
    if (sale.get("quantity") or 0) <= 0 or (sale.get("unit_price") or 0) <= 0:
        return []
    sale["sales_amount"] = round(sale["quantity"] * sale["unit_price"], 2)
    return [sale]


# Attach the event time to each element so windows use when the sale HAPPENED, not when it arrived
def with_event_timestamp(sale):
    event_seconds = datetime.fromisoformat(sale["event_time"]).timestamp()
    return window.TimestampedValue(sale, event_seconds)


# Combine (sale_count, revenue) pairs; Beam may call this on partial results, so input and output have the same shape
def add_counts_and_revenue(count_revenue_pairs):
    total_count, total_revenue = 0, 0.0
    for sale_count, revenue in count_revenue_pairs:
        total_count += sale_count
        total_revenue += revenue
    return total_count, total_revenue


class FormatWindowResult(beam.DoFn):
    # Turn (store_id, (sale_count, revenue)) plus its window into an output row
    def process(self, element, window_info=beam.DoFn.WindowParam, pane_info=beam.DoFn.PaneInfoParam):
        store_id, (sale_count, revenue) = element
        yield {
            "window_start": window_info.start.to_utc_datetime().isoformat(),
            "window_end": window_info.end.to_utc_datetime().isoformat(),
            "store_id": store_id,
            "sale_count": sale_count,
            "revenue": round(revenue, 2),
            "pane_timing": pane_info.timing,  # 0 = early, 1 = on time, 2 = late refinement
        }


class StoreRevenuePerWindow(beam.PTransform):
    """Validated, deduplicated sales -> one row per store per 5-minute window (with late refinements)."""

    def expand(self, raw_messages):
        return (
            raw_messages
            | "ParseAndValidate" >> beam.FlatMap(parse_and_validate)
            | "AddEventTime" >> beam.Map(with_event_timestamp)
            # Dedup POS retries: remember each sale_event_id for 1 hour of event time
            | "KeyByEventId" >> beam.Map(lambda sale: (sale["sale_event_id"], sale))
            | "DropDuplicates" >> DeduplicatePerKey(event_time_duration=Duration(seconds=3600))
            | "DropKey" >> beam.Values()
            # 5-minute fixed windows; fire when the watermark passes, then again for each late sale
            | "Window" >> beam.WindowInto(
                window.FixedWindows(WINDOW_SECONDS),
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
                allowed_lateness=Duration(seconds=ALLOWED_LATENESS_SECONDS),
                accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
            )
            | "KeyByStore" >> beam.Map(lambda sale: (sale["store_id"], (1, sale["sales_amount"])))
            | "SumPerStore" >> beam.CombinePerKey(add_counts_and_revenue)
            | "Format" >> beam.ParDo(FormatWindowResult())
        )


def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input_file", help="Local/GCS JSON-lines files (batch mode)")
    parser.add_argument("--input_subscription", help="Pub/Sub subscription (streaming mode)")
    parser.add_argument("--output_file", help="Local/GCS output prefix")
    parser.add_argument("--output_table", help="BigQuery table PROJECT:DATASET.TABLE")
    known_arguments, pipeline_arguments = parser.parse_known_args(argv)

    options = PipelineOptions(pipeline_arguments)
    if known_arguments.input_subscription:
        options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as pipeline:
        # Source: Pub/Sub in streaming mode, files in batch mode; the windowing logic is identical
        if known_arguments.input_subscription:
            raw_messages = (
                pipeline
                | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=known_arguments.input_subscription)
                | "Decode" >> beam.Map(lambda message_bytes: message_bytes.decode("utf-8"))
            )
        else:
            raw_messages = pipeline | "ReadFiles" >> beam.io.ReadFromText(known_arguments.input_file)

        store_windows = raw_messages | "StoreRevenuePerWindow" >> StoreRevenuePerWindow()

        # Sink: BigQuery for Dataflow, text files for local runs
        if known_arguments.output_table:
            store_windows | "WriteBigQuery" >> beam.io.WriteToBigQuery(
                known_arguments.output_table,
                schema="window_start:TIMESTAMP,window_end:TIMESTAMP,store_id:STRING,sale_count:INTEGER,revenue:FLOAT,pane_timing:INTEGER",
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            )
        else:
            store_windows | "ToJson" >> beam.Map(json.dumps) | "WriteFiles" >> beam.io.WriteToText(known_arguments.output_file)


if __name__ == "__main__":
    run()
