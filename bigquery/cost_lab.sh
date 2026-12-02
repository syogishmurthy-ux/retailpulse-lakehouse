#!/usr/bin/env bash
# BigQuery charges by bytes scanned. A dry run tells you the bytes BEFORE you pay.
# Usage: PROJECT_ID=my-project ./bigquery/cost_lab.sh
set -euo pipefail
: "${PROJECT_ID:?set PROJECT_ID}"

# Print the bytes a query would scan, without running it
bytes_for() {
  bq query --use_legacy_sql=false --dry_run --format=json "$2" \
    | python -c "import json,sys; print(f'{sys.argv[1]:55s} {int(json.load(sys.stdin)[\"statistics\"][\"totalBytesProcessed\"]):>14,d} bytes')" "$1"
}

LAST_DAY="(SELECT MAX(sale_date) FROM \`$PROJECT_ID.retailpulse_gold.fact_sales\`)"

bytes_for "1. SELECT * (every column, every partition)" \
  "SELECT * FROM \`$PROJECT_ID.retailpulse_gold.fact_sales\`"
bytes_for "2. Two columns only (columnar storage)" \
  "SELECT store_id, sales_amount FROM \`$PROJECT_ID.retailpulse_gold.fact_sales\`"
bytes_for "3. Two columns, one day (partition pruning)" \
  "SELECT store_id, sales_amount FROM \`$PROJECT_ID.retailpulse_gold.fact_sales\` WHERE sale_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)"
bytes_for "4. One day, one store (pruning + clustering)" \
  "SELECT store_id, sales_amount FROM \`$PROJECT_ID.retailpulse_gold.fact_sales\` WHERE sale_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY) AND store_id = 'S001'"
bytes_for "5. Filter via subquery (pruning can't happen at plan time)" \
  "SELECT store_id, sales_amount FROM \`$PROJECT_ID.retailpulse_gold.fact_sales\` WHERE sale_date = $LAST_DAY"
echo
echo "Note: dry runs show bytes BEFORE clustering pruning, so #4 may equal #3 here; the job's actual bytes billed (in the job details) will be lower."
