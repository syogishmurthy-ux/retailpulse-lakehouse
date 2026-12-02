-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05 · Gold: star schema and business answers
-- MAGIC **Simple picture:** silver is a clean warehouse shelf. Gold is the shop window: arranged so a manager finds the answer in one glance.
-- MAGIC
-- MAGIC **Star schema:** one big **fact** table of events (sales) in the middle, small **dimension** tables around it (store, product, date, supplier) that describe the who/what/when.
-- MAGIC
-- MAGIC Plain SQL, CTE style. The catalog comes from the `catalog` widget, so the same notebook runs in every environment.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'retailpulse_dev';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- Date dimension: one row per calendar day
CREATE OR REPLACE TABLE gold.dim_date AS
WITH calendar_days AS (
    SELECT explode(sequence(DATE'2024-01-01', DATE'2027-12-31', INTERVAL 1 DAY)) AS calendar_date
)
SELECT
    CAST(date_format(calendar_date, 'yyyyMMdd') AS INT) AS date_key,
    calendar_date,
    year(calendar_date) AS calendar_year,
    month(calendar_date) AS calendar_month,
    date_format(calendar_date, 'MMMM') AS month_name,
    weekofyear(calendar_date) AS week_of_year,
    date_format(calendar_date, 'EEEE') AS day_name,
    dayofweek(calendar_date) IN (1, 7) AS is_weekend
FROM calendar_days;

-- COMMAND ----------

-- Store dimension
CREATE OR REPLACE TABLE gold.dim_store AS
SELECT
    store_id,
    store_name,
    city,
    region,
    CAST(opened_date AS DATE) AS opened_date
FROM silver.stores;

-- COMMAND ----------

-- Supplier dimension
CREATE OR REPLACE TABLE gold.dim_supplier AS
SELECT
    supplier_id,
    supplier_name,
    CAST(promised_lead_time_days AS INT) AS promised_lead_time_days
FROM silver.suppliers;

-- COMMAND ----------

-- Product dimension (SCD Type 2): one row per product version; the first version is stretched back
-- to the beginning of time so late sales that happened before our first load still find a version
CREATE OR REPLACE TABLE gold.dim_product AS
WITH first_version_per_product AS (
    SELECT
        product_id,
        MIN(sequence_number) AS first_sequence_number
    FROM silver.product_history
    GROUP BY product_id
)
SELECT
    concat(product_history.product_id, '-', product_history.sequence_number) AS product_version_key,
    product_history.product_id,
    product_history.product_name,
    product_history.category,
    product_history.supplier_id,
    product_history.unit_price AS list_price,
    CASE
        WHEN product_history.sequence_number = first_version_per_product.first_sequence_number
            THEN TIMESTAMP'1900-01-01 00:00:00'
        ELSE product_history.valid_from
    END AS effective_from,
    COALESCE(product_history.valid_to, TIMESTAMP'9999-12-31 00:00:00') AS effective_to,
    product_history.is_current
FROM silver.product_history AS product_history
INNER JOIN first_version_per_product
    ON product_history.product_id = first_version_per_product.product_id;

-- COMMAND ----------

-- Sales fact: each sale joined to the product version that was valid at the moment of the sale
CREATE OR REPLACE TABLE gold.fact_sales
CLUSTER BY (sale_date_key, store_id)
AS
WITH sales AS (
    SELECT
        sale_event_id,
        store_id,
        product_id,
        quantity,
        unit_price,
        sales_amount,
        event_time,
        sale_date,
        payment_type,
        promo_code
    FROM silver.sales_events
),

sales_with_product_version AS (
    SELECT
        sales.*,
        dim_product.product_version_key,
        dim_product.category,
        dim_product.list_price
    FROM sales
    LEFT JOIN gold.dim_product AS dim_product
        ON sales.product_id = dim_product.product_id
       AND sales.event_time >= dim_product.effective_from
       AND sales.event_time < dim_product.effective_to
)

SELECT
    sale_event_id,
    CAST(date_format(sale_date, 'yyyyMMdd') AS INT) AS sale_date_key,
    store_id,
    product_id,
    product_version_key,
    category,
    quantity,
    unit_price,
    list_price,
    sales_amount,
    payment_type,
    promo_code,
    event_time
FROM sales_with_product_version;

-- COMMAND ----------

-- Business answer 1: how much did each store sell each day
CREATE OR REPLACE TABLE gold.daily_store_sales AS
WITH store_day_totals AS (
    SELECT
        sale_date_key,
        store_id,
        COUNT(*) AS sale_count,
        SUM(quantity) AS units_sold,
        SUM(sales_amount) AS revenue
    FROM gold.fact_sales
    GROUP BY sale_date_key, store_id
)

SELECT
    dim_date.calendar_date,
    dim_store.store_name,
    dim_store.city,
    dim_store.region,
    store_day_totals.sale_count,
    store_day_totals.units_sold,
    store_day_totals.revenue,
    ROUND(store_day_totals.revenue / store_day_totals.sale_count, 2) AS average_basket_value
FROM store_day_totals
INNER JOIN gold.dim_date AS dim_date
    ON store_day_totals.sale_date_key = dim_date.date_key
INNER JOIN gold.dim_store AS dim_store
    ON store_day_totals.store_id = dim_store.store_id;

-- COMMAND ----------

-- Business answer 2: which suppliers deliver late
CREATE OR REPLACE TABLE gold.supplier_delivery_performance AS
WITH delivered_shipments AS (
    SELECT
        supplier_id,
        shipment_id,
        is_on_time,
        delay_hours
    FROM silver.shipments_current
    WHERE is_delivered = true
),

supplier_totals AS (
    SELECT
        supplier_id,
        COUNT(*) AS delivered_shipment_count,
        SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) AS on_time_shipment_count,
        ROUND(AVG(CASE WHEN is_on_time THEN 0 ELSE delay_hours END), 1) AS average_delay_hours_when_late
    FROM delivered_shipments
    GROUP BY supplier_id
)

SELECT
    dim_supplier.supplier_name,
    dim_supplier.promised_lead_time_days,
    supplier_totals.delivered_shipment_count,
    supplier_totals.on_time_shipment_count,
    ROUND(100.0 * supplier_totals.on_time_shipment_count / supplier_totals.delivered_shipment_count, 1) AS on_time_percentage,
    supplier_totals.average_delay_hours_when_late
FROM supplier_totals
INNER JOIN gold.dim_supplier AS dim_supplier
    ON supplier_totals.supplier_id = dim_supplier.supplier_id;

-- COMMAND ----------

-- Business answer 3: which products will run out soon
-- Assumption (stated in the README): every store starts with 150 units of every product
CREATE OR REPLACE TABLE gold.inventory_stockout_risk AS
WITH units_received AS (
    SELECT
        store_id,
        product_id,
        SUM(quantity) AS received_units
    FROM silver.shipments_current
    WHERE is_delivered = true
    GROUP BY store_id, product_id
),

units_sold AS (
    SELECT
        store_id,
        product_id,
        SUM(quantity) AS sold_units
    FROM gold.fact_sales
    GROUP BY store_id, product_id
),

units_sold_last_seven_days AS (
    SELECT
        store_id,
        product_id,
        SUM(quantity) / 7.0 AS average_daily_units
    FROM gold.fact_sales
    WHERE event_time >= current_timestamp() - INTERVAL 7 DAYS
    GROUP BY store_id, product_id
),

stock_position AS (
    SELECT
        units_sold.store_id,
        units_sold.product_id,
        150 + COALESCE(units_received.received_units, 0) - units_sold.sold_units AS stock_on_hand,
        COALESCE(units_sold_last_seven_days.average_daily_units, 0) AS average_daily_units
    FROM units_sold
    LEFT JOIN units_received
        ON units_sold.store_id = units_received.store_id
       AND units_sold.product_id = units_received.product_id
    LEFT JOIN units_sold_last_seven_days
        ON units_sold.store_id = units_sold_last_seven_days.store_id
       AND units_sold.product_id = units_sold_last_seven_days.product_id
),

stock_with_cover AS (
    SELECT
        store_id,
        product_id,
        stock_on_hand,
        average_daily_units,
        CASE
            WHEN average_daily_units > 0 THEN ROUND(stock_on_hand / average_daily_units, 1)
        END AS days_of_cover
    FROM stock_position
)

SELECT
    store_id,
    product_id,
    stock_on_hand,
    ROUND(average_daily_units, 2) AS average_daily_units,
    days_of_cover,
    CASE
        WHEN days_of_cover < 3 THEN 'HIGH'
        WHEN days_of_cover < 7 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS stockout_risk
FROM stock_with_cover;

-- COMMAND ----------

-- Data check: revenue in gold must equal revenue in silver (no rows lost or doubled by the SCD2 join)
WITH silver_revenue AS (
    SELECT SUM(sales_amount) AS total_revenue FROM silver.sales_events
),

gold_revenue AS (
    SELECT SUM(sales_amount) AS total_revenue FROM gold.fact_sales
)

SELECT
    silver_revenue.total_revenue AS silver_total_revenue,
    gold_revenue.total_revenue AS gold_total_revenue,
    silver_revenue.total_revenue = gold_revenue.total_revenue AS revenue_matches
FROM silver_revenue
CROSS JOIN gold_revenue;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Checkpoint questions
-- MAGIC 1. Why does `fact_sales` join on a **time range** instead of just `product_id`? What wrong answer do you get otherwise?
-- MAGIC 2. The last cell compares silver and gold revenue. Which bug would make them differ? (Hint: overlapping effective dates.)
-- MAGIC 3. Every gold table is rebuilt fully each run. At 1 billion sales rows, what would you change? (Hint: incremental MERGE, materialized views.)
-- MAGIC 4. Why is `CLUSTER BY (sale_date_key, store_id)` a good choice for `fact_sales`?
