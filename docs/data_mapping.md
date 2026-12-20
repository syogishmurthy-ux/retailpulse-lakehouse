# RetailPulse: source-to-target mapping (v2)

How every field travels from source to gold. "→" means "becomes". Bronze always keeps the source fields unchanged and adds three audit columns:

| Audit column | Rule |
|---|---|
| `_ingested_at` | `current_timestamp()` at ingestion |
| `_source_file` | `_metadata.file_path`: the landing file the row came from |
| `_rescued_data` | Auto Loader: values that didn't fit the inferred schema (normally null) |

---

## 1. Sales events

**Source:** POS tills · `landing/raw/sales_events/*.json` · grain: one sale line per event (duplicates possible)

| Source field | Type | Silver `silver.sales_events` | Gold `gold.fact_sales` | Rule |
|---|---|---|---|---|
| `sale_event_id` | string | `sale_event_id` | `sale_event_id` | Business key. MERGE inserts only if not already present (dedup) |
| `store_id` | string | `store_id` | `store_id` | Must not be null, else quarantined (`store_id_present`) |
| `product_id` | string | `product_id` | `product_id` | Must not be null (`product_id_present`) |
| `quantity` | long | `quantity` INT | `quantity` | Cast to int; must be > 0 (`quantity_positive`) |
| `unit_price` | double | `unit_price` DECIMAL(10,2) | `unit_price` | Cast; must be > 0 (`unit_price_positive`) |
| (derived) | | `sales_amount` DECIMAL(12,2) | `sales_amount` | `quantity × unit_price` |
| `event_time` | string ISO-8601 | `event_time` TIMESTAMP | `event_time` | `to_timestamp` |
| (derived) | | `sale_date` DATE | `sale_date_key` INT | `to_date(event_time)` → `yyyyMMdd` |
| `payment_type` | string | `payment_type` | `payment_type` | As is |
| `promo_code` | string, from batch 4 | `promo_code` | `promo_code` | Null for earlier batches (schema drift) |
| `loyalty_phone` | string, ~30% filled | `loyalty_phone` (**PII**, tagged, masked) | **not carried** | Data minimisation: PII stops at silver. Mask shows last 4 digits unless the user is in `pii_readers` |
| (lookup) | | | `product_version_key`, `category`, `list_price` | From `dim_product` where `effective_from ≤ event_time < effective_to` |
| `_ingested_at` | | `_ingested_at` | | Kept for lineage |

**Rejects:** rows failing any rule → `ops.quarantine_sales_events` with `failed_rules ARRAY<STRING>`, `_source_file` and `quarantined_at`.

---

## 2. Product changes (CDC)

**Source:** product master · `landing/raw/product_changes/*.json` · grain: one change event (INSERT / UPDATE / DELETE), replays possible

| Source field | Silver `silver.product_history` | Gold `gold.dim_product` | Rule |
|---|---|---|---|
| `product_id` | `product_id` | `product_id` | Business key |
| `sequence_number` | `sequence_number` BIGINT | part of `product_version_key` | Orders changes. Replays share the same `(product_id, sequence_number)` and are dropped |
| `operation` | (not stored) | | `DELETE` closes the current row; nothing is inserted |
| `product_name` | `product_name` | `product_name` | As is |
| `category` | `category` | `category` | As is |
| `supplier_id` | `supplier_id` | `supplier_id` | As is |
| `unit_price` | `unit_price` DECIMAL(10,2) | `list_price` | Cast |
| `changed_at` | `valid_from` TIMESTAMP | `effective_from` | First version per product → `1900-01-01` in gold |
| (next change) | `valid_to` | `effective_to` | `changed_at` of the next version; open rows → `9999-12-31` in gold |
| (derived) | `is_current` | `is_current` | True for the latest non-deleted version |
| (derived) | | `product_version_key` | `product_id || '-' || sequence_number` |

---

### 2a. Product changes from Postgres via Debezium (real CDC source)

**Source:** Kafka topic `retailpulse.public.products` → `kafka_to_landing.py` → same `landing/raw/product_changes/` folder

| Debezium field | `product_changes` field | Rule (`src/retailpulse/cdc.py`) |
|---|---|---|
| `op` = `c` / `r` | `operation` = INSERT | `r` = row from the initial snapshot |
| `op` = `u` | `operation` = UPDATE | uses the `after` image |
| `op` = `d` | `operation` = DELETE | uses the `before` image; `unit_price` = null |
| `source.lsn` | `sequence_number` | WAL position, always increasing |
| `source.ts_ms` | `changed_at` | epoch ms → ISO-8601 UTC |
| `after.*` / `before.*` | `product_id`, `product_name`, `category`, `supplier_id`, `unit_price` | as is |
| tombstone (null value) | dropped | follows every DELETE for Kafka log compaction |

---

## 3. Shipment updates

**Source:** supplier portal · `landing/raw/shipment_updates/*.json` · grain: one status update per shipment (SHIPPED → IN_TRANSIT → DELIVERED), out of order

| Source field | Silver `silver.shipments_current` | Gold | Rule |
|---|---|---|---|
| `shipment_id` | `shipment_id` | | Business key; one row per shipment |
| `supplier_id` | `supplier_id` | `supplier_delivery_performance` | As is |
| `store_id`, `product_id` | same | `inventory_stockout_risk` | As is |
| `quantity` | `quantity` INT | `received_units` (sum) | Cast; counted only when delivered |
| `status` | `status` | | Latest by `status_time` |
| `status_time` | `status_time` TIMESTAMP | | MERGE updates only if newer than the stored value |
| `shipped_at`, `expected_at`, `delivered_at` | TIMESTAMP | | `to_timestamp` |
| (derived) | `is_delivered` | filter | `status = 'DELIVERED'` |
| (derived) | `is_on_time` | `on_time_shipment_count` | `delivered_at ≤ expected_at` |
| (derived) | `delay_hours` | `average_delay_hours_when_late` | `(delivered_at − expected_at)` in hours |

---

## 4. Reference data

| Source | Silver | Gold | Rule |
|---|---|---|---|
| `stores.store_id, store_name, city, region` | `silver.stores` | `gold.dim_store` | Latest row per `store_id` |
| `stores.opened_date` (string) | `opened_date` | `opened_date` DATE | Cast in gold |
| `suppliers.supplier_id, supplier_name` | `silver.suppliers` | `gold.dim_supplier` | Latest row per `supplier_id` |
| `suppliers.promised_lead_time_days` | same | INT | Cast |
| (generated) | | `gold.dim_date` | One row per day, 2024-01-01 → 2027-12-31 |

---

## 5. Gold business tables

| Table | Grain | Measures | Built from |
|---|---|---|---|
| `daily_store_sales` | store × day | `sale_count`, `units_sold`, `revenue`, `average_basket_value` | `fact_sales` + `dim_date` + `dim_store` |
| `supplier_delivery_performance` | supplier | `delivered_shipment_count`, `on_time_shipment_count`, `on_time_percentage`, `average_delay_hours_when_late` | `silver.shipments_current` + `dim_supplier` |
| `inventory_stockout_risk` | store × product | `stock_on_hand` = 150 + received − sold, `average_daily_units` (last 7 days), `days_of_cover`, `stockout_risk` (HIGH < 3, MEDIUM < 7, else LOW) | `fact_sales` + `silver.shipments_current` |

## 5a. Real-time, features and ops tables

| Table | Grain | Built from | Columns and rules |
|---|---|---|---|
| `gold.sales_5min_by_store` | store × 5-minute window | `silver.sales_events` stream (notebook 07) | `window_start`, `window_end`, `sale_count`, `units_sold`, `revenue`; watermark 3 h; append mode (final rows only) |
| `gold.demand_features` | store × product × day (PK) | `gold.fact_sales` (notebook 10) | `units_sold`, `average_unit_price`, `had_promotion`, `units_sold_previous_day`, `units_sold_same_day_last_week`, `average_units_previous_seven_days` (previous 7 rows only), `day_of_week`, `is_weekend` |
| `ops.quarantine_sales_events` | rejected sale event | notebook 04 | source columns + `failed_rules`, `_source_file`, `quarantined_at` |
| `ops.data_quality_results` | check × run | notebook 08 | `dataset`, `check_name`, `check_type`, `severity`, `passed`, `observed`, `run_id`, `checked_at` |
| `ops.performance_results` | experiment variant × run | notebook 06 | `experiment`, `variant`, `seconds`, `note`, `row_count`, `measured_at` |
| `ops.region_access` | user × region | notebook 09 | drives the `gold.daily_store_sales` row filter |

## 5b. The same tables on other platforms

| Databricks | dbt (`dbt_*` schemas) | BigQuery | Snowflake |
|---|---|---|---|
| `silver.sales_events` | `stg_sales_events` | `retailpulse_silver.sales_events` (partition `sale_date`, cluster `store_id, product_id`) | `silver.sales_events` (Stream + Task) |
| `silver.product_history` | `stg_product_versions`, `product_price_snapshot` | `retailpulse_silver.product_history` | `silver.product_history` (dynamic table) |
| `silver.shipments_current` | `stg_shipments` | `retailpulse_silver.shipments_current` | n/a |
| `gold.dim_product` | `dim_product` | `retailpulse_gold.dim_product` | n/a |
| `gold.fact_sales` | `fct_sales` (incremental) | `retailpulse_gold.fact_sales` | n/a |
| `gold.daily_store_sales` | `daily_store_sales` | `retailpulse_gold.daily_store_sales` | `gold.daily_store_sales` (dynamic table) |
| `gold.sales_5min_by_store` | n/a | `retailpulse_gold.sales_5min_by_store` (from Beam) | n/a |

## 6. Reconciliation checks

| Check | Expected | Where |
|---|---|---|
| `SUM(silver.sales_events.sales_amount)` = `SUM(gold.fact_sales.sales_amount)` | equal | last cell of notebook 05 |
| contracts: schema, not-null, unique, rules, freshness, volume | all critical checks pass | notebook 08 (job stops otherwise) |
| dbt `assert_gold_revenue_matches_silver` | returns 0 rows | `dbt build` |
| Airflow `check_silver_freshness`, `check_gold_reconciles` | `assert_true` passes | `retailpulse_daily` DAG |
| BigQuery revenue reconciliation | `revenue_matches = true` | last statement of `02_gold.sql` |
