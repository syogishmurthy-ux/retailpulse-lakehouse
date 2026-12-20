# RetailPulse: data model

Three views: the **gold star schema** (what analysts query), the **silver entity model** (clean business entities), and the **serving tables** derived from gold. Column-level rules live in [data_mapping.md](data_mapping.md).

PK = primary (business or surrogate) key · FK = joins to another table · grain = what one row means.

---

## 1. Gold: star schema

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : "sale_date_key"
    DIM_STORE ||--o{ FACT_SALES : "store_id"
    DIM_PRODUCT ||--o{ FACT_SALES : "product_version_key (point-in-time)"
    DIM_SUPPLIER ||--o{ DIM_PRODUCT : "supplier_id"

    FACT_SALES {
        string sale_event_id PK "grain: one sale line"
        int sale_date_key FK
        string store_id FK
        string product_id "natural key"
        string product_version_key FK "SCD2 version valid at event_time"
        string category "copied from version"
        int quantity "additive"
        decimal unit_price "price paid"
        decimal list_price "price on the product master"
        decimal sales_amount "additive"
        string payment_type
        string promo_code
        timestamp event_time
    }
    DIM_PRODUCT {
        string product_version_key PK "product_id-sequence_number"
        string product_id "natural key"
        string product_name
        string category
        string supplier_id FK
        decimal list_price
        timestamp effective_from "first version = 1900-01-01"
        timestamp effective_to "open version = 9999-12-31"
        boolean is_current
    }
    DIM_STORE {
        string store_id PK
        string store_name
        string city
        string region "row-filter column"
        date opened_date
    }
    DIM_SUPPLIER {
        string supplier_id PK
        string supplier_name
        int promised_lead_time_days
    }
    DIM_DATE {
        int date_key PK "yyyyMMdd"
        date calendar_date
        int calendar_year
        int calendar_month
        string month_name
        int week_of_year
        string day_name
        boolean is_weekend
    }
```

**Modelling choices**

| Choice | Why |
|---|---|
| Fact grain = one sale line (`sale_event_id`) | lowest grain, so any aggregate can be built from it |
| Point-in-time join to `dim_product` via `effective_from ≤ event_time < effective_to` | revenue by category uses the category **at the time of sale** |
| `product_version_key` surrogate key | one key identifies a version; facts don't need range joins at query time |
| `dim_date` as `yyyyMMdd` integer key | small, sortable, readable, joins cheaply |
| `region` lives on `dim_store` (no separate region dimension) | only 4 regions: a star, not a snowflake |
| No PII in gold | `loyalty_phone` stops at silver (data minimisation) |
| Measures `quantity`, `sales_amount` fully additive | safe to SUM across any dimension |

---

## 2. Silver: entity model

```mermaid
erDiagram
    STORES ||--o{ SALES_EVENTS : "store_id"
    PRODUCT_HISTORY ||--o{ SALES_EVENTS : "product_id + time range"
    SUPPLIERS ||--o{ PRODUCT_HISTORY : "supplier_id"
    SUPPLIERS ||--o{ SHIPMENTS_CURRENT : "supplier_id"
    STORES ||--o{ SHIPMENTS_CURRENT : "store_id"
    PRODUCT_HISTORY ||--o{ SHIPMENTS_CURRENT : "product_id"

    SALES_EVENTS {
        string sale_event_id PK "dedup key (insert-only MERGE)"
        string store_id FK
        string product_id FK
        int quantity
        decimal unit_price
        decimal sales_amount
        timestamp event_time
        date sale_date "clustered with store_id"
        string payment_type
        string promo_code "added by schema drift"
        string loyalty_phone "PII: tagged and masked"
        timestamp _ingested_at
    }
    PRODUCT_HISTORY {
        string product_id PK "with sequence_number"
        bigint sequence_number PK "ordering key (generator seq or Debezium LSN)"
        string product_name
        string category
        string supplier_id FK
        decimal unit_price
        timestamp valid_from
        timestamp valid_to "null = open"
        boolean is_current
    }
    SHIPMENTS_CURRENT {
        string shipment_id PK "SCD1: newest status_time wins"
        string supplier_id FK
        string store_id FK
        string product_id FK
        int quantity
        string status "SHIPPED, IN_TRANSIT or DELIVERED"
        timestamp status_time
        timestamp shipped_at
        timestamp expected_at
        timestamp delivered_at
        boolean is_delivered
        boolean is_on_time
        double delay_hours
    }
    STORES {
        string store_id PK
        string store_name
        string city
        string region
        string opened_date
    }
    SUPPLIERS {
        string supplier_id PK
        string supplier_name
        bigint promised_lead_time_days
    }
```

| Table | Type | Key | History |
|---|---|---|---|
| `sales_events` | transaction (append-like) | `sale_event_id` | immutable events |
| `product_history` | SCD Type 2 | `product_id` + `sequence_number` | every version kept |
| `shipments_current` | SCD Type 1 (current state) | `shipment_id` | latest only |
| `stores`, `suppliers` | reference | `store_id`, `supplier_id` | overwritten |

---

## 3. Serving tables (built from gold and silver)

```mermaid
erDiagram
    FACT_SALES ||--o{ DAILY_STORE_SALES : "aggregated"
    FACT_SALES ||--o{ INVENTORY_STOCKOUT_RISK : "units sold"
    SHIPMENTS_CURRENT ||--o{ INVENTORY_STOCKOUT_RISK : "units received"
    SHIPMENTS_CURRENT ||--o{ SUPPLIER_DELIVERY_PERFORMANCE : "aggregated"
    FACT_SALES ||--o{ DEMAND_FEATURES : "daily units"
    SALES_EVENTS ||--o{ SALES_5MIN_BY_STORE : "windowed stream"

    DAILY_STORE_SALES {
        date calendar_date "grain: store x day"
        string store_name
        string region "row filter applied"
        bigint sale_count
        bigint units_sold
        decimal revenue
        decimal average_basket_value
    }
    SUPPLIER_DELIVERY_PERFORMANCE {
        string supplier_name "grain: supplier"
        int promised_lead_time_days
        bigint delivered_shipment_count
        bigint on_time_shipment_count
        decimal on_time_percentage
        double average_delay_hours_when_late
    }
    INVENTORY_STOCKOUT_RISK {
        string store_id "grain: store x product"
        string product_id
        bigint stock_on_hand "150 + received - sold"
        double average_daily_units "last 7 days"
        double days_of_cover
        string stockout_risk "HIGH, MEDIUM or LOW"
    }
    DEMAND_FEATURES {
        string store_id PK "grain: store x product x day"
        string product_id PK
        date sale_date PK
        bigint units_sold "label"
        double average_unit_price
        boolean had_promotion
        bigint units_sold_previous_day
        bigint units_sold_same_day_last_week
        double average_units_previous_seven_days "earlier days only"
        int day_of_week
        boolean is_weekend
    }
    SALES_5MIN_BY_STORE {
        timestamp window_start "grain: store x 5-min window"
        timestamp window_end
        string store_id
        bigint sale_count
        bigint units_sold
        decimal revenue
    }
```

---

## 4. Operational tables (`ops`)

| Table | Grain | Purpose |
|---|---|---|
| `quarantine_sales_events` | one rejected event | bad rows with `failed_rules` and source file |
| `data_quality_results` | one check × run | contract results; drives the dashboard health tile |
| `performance_results` | one experiment variant × run | measured tuning numbers |
| `region_access` | user × region | mapping table for the row filter |

## 5. Checkpoint questions
1. What's the grain of each table in section 3, and which of their measures are additive?
2. Why is `region` on `dim_store` instead of a `dim_region` table? When would you split it out?
3. `inventory_stockout_risk` mixes two facts (sales and shipments). What's the name of this pattern, and what's the risk?
4. Draw the star schema from memory, including the point-in-time join.
