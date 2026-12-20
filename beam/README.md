# Apache Beam on Dataflow: Google's streaming model

## Lesson
**Simple picture:** Beam asks four questions about every result:
1. **What** are you computing? → revenue per store
2. **Where** in event time? → 5-minute fixed windows
3. **When** in processing time do you emit? → when the watermark passes the window end, then again for each late sale
4. **How** do refinements relate? → accumulating: each late firing gives the updated total

That's the Dataflow model (the paper behind Beam, Flink's model and Spark's watermarks). Google interviewers know it well.

**Interview words:** PCollection, PTransform, ParDo, DoFn, CombinePerKey, windowing (fixed / sliding / session), watermark, triggers (`AfterWatermark`, early and late firings), allowed lateness, accumulating vs discarding panes, `DeduplicatePerKey`, runners (Direct, Dataflow, Flink), autoscaling, Streaming Engine.

## Spark ↔ Beam

| | Spark Structured Streaming (notebook 07) | Beam (this folder) |
|---|---|---|
| Late data | watermark drops data older than the threshold | `allowed_lateness` + late triggers **update** results |
| Output | append (final) or update mode | panes: on-time, then late refinements (`pane_timing`) |
| Dedup | `dropDuplicatesWithinWatermark` | `DeduplicatePerKey` |
| Runs on | Databricks / any Spark | Dataflow, Flink, Spark, Direct |

## Run it
```bash
pip install -r beam/requirements.txt
pytest beam/                                                   # unit test on the Direct runner

# local batch run over generated files (free)
python -m retailpulse.cli --batches 2 --output data
python beam/sales_windows_pipeline.py --input_file "data/sales_events/*.json" --output_file /tmp/store_windows

# Dataflow streaming ($300 trial; set a budget alert first, and cancel the job afterwards!)
gcloud pubsub topics create pos-sales
gcloud pubsub subscriptions create pos-sales-dataflow --topic pos-sales
python beam/publish_to_pubsub.py --project <PROJECT> &
python beam/sales_windows_pipeline.py --streaming \
  --input_subscription projects/<PROJECT>/subscriptions/pos-sales-dataflow \
  --output_table <PROJECT>:retailpulse_gold.sales_5min_by_store \
  --runner DataflowRunner --project <PROJECT> --region asia-south1 --temp_location gs://<BUCKET>/tmp
gcloud dataflow jobs cancel <JOB_ID> --region asia-south1      # streaming jobs bill until cancelled
```

## Checkpoint questions
1. A sale at 10:03 arrives at 10:12. Window 10:00–10:05, allowed lateness 10 min. What gets emitted, and when?
2. Accumulating vs discarding: which one would double count if the sink simply appends?
3. Why is the dedup step before windowing and not after?
4. Why are the Beam tests kept out of the main CI suite? What would you do in a real team?
