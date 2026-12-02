# RetailPulse: source-to-target mapping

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

## 6. Reconciliation checks

| Check | Expected | Where |
|---|---|---|
| `SUM(silver.sales_events.sales_amount)` = `SUM(gold.fact_sales.sales_amount)` | equal | last cell of notebook 05 |
| silver sales + quarantine ≥ distinct bronze `sale_event_id` | true | add in Level 3 data tests |
| one `is_current = true` row per product in `product_history` | true | add in Level 3 data tests |
