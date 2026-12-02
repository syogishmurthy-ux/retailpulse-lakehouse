#!/usr/bin/env bash
# Load generated JSON files into BigQuery raw tables (sandbox works: no billing needed).
# Usage: PROJECT_ID=my-project ./bigquery/load_raw.sh
set -euo pipefail
: "${PROJECT_ID:?set PROJECT_ID}"
LOCATION="${LOCATION:-asia-south1}"

# 1. Generate 14 days of data locally
python -m retailpulse.cli --batches 14 --output data

# 2. One dataset per layer
for dataset in retailpulse_raw retailpulse_silver retailpulse_gold; do
  bq --location="$LOCATION" mk --dataset --force "$PROJECT_ID:$dataset"
done

# 3. Load every entity; --autodetect infers the schema, ALLOW_FIELD_ADDITION accepts new columns (schema drift)
for entity in stores suppliers product_changes sales_events shipment_updates; do
  for file in data/"$entity"/*.json; do
    bq load --source_format=NEWLINE_DELIMITED_JSON --autodetect --schema_update_option=ALLOW_FIELD_ADDITION \
      "$PROJECT_ID:retailpulse_raw.$entity" "$file"
  done
done
echo "Raw tables loaded. Next: run sql/01_silver.sql and sql/02_gold.sql in the BigQuery console or with bq query."
