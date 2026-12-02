-- Gold in BigQuery: fact partitioned by day and clustered by store + product, so the common
-- question "revenue for these stores on these days" scans only the blocks it needs.

CREATE OR REPLACE TABLE retailpulse_gold.dim_product
AS
WITH first_version_per_product AS (
    SELECT
        product_id,
        MIN(sequence_number) AS first_sequence_number
    FROM retailpulse_silver.product_history
    GROUP BY product_id
)

SELECT
    CONCAT(product_history.product_id, '-', CAST(product_history.sequence_number AS STRING)) AS product_version_key,
    product_history.product_id,
    product_history.product_name,
    product_history.category,
    product_history.unit_price AS list_price,
    CASE
        WHEN product_history.sequence_number = first_version_per_product.first_sequence_number
            THEN TIMESTAMP '1900-01-01 00:00:00+00'
        ELSE product_history.valid_from
    END AS effective_from,
    COALESCE(product_history.valid_to, TIMESTAMP '9999-12-31 00:00:00+00') AS effective_to,
    product_history.is_current
FROM retailpulse_silver.product_history AS product_history
INNER JOIN first_version_per_product
    ON product_history.product_id = first_version_per_product.product_id;

CREATE OR REPLACE TABLE retailpulse_gold.fact_sales
PARTITION BY sale_date
CLUSTER BY store_id, product_id
OPTIONS (require_partition_filter = false)
AS
SELECT
    sales.sale_event_id,
    sales.sale_date,
    sales.store_id,
    sales.product_id,
    dim_product.product_version_key,
    dim_product.category,
    sales.quantity,
    sales.unit_price,
    sales.sales_amount,
    sales.payment_type,
    sales.event_time
FROM retailpulse_silver.sales_events AS sales
LEFT JOIN retailpulse_gold.dim_product AS dim_product
    ON sales.product_id = dim_product.product_id
   AND sales.event_time >= dim_product.effective_from
   AND sales.event_time < dim_product.effective_to;

CREATE OR REPLACE TABLE retailpulse_gold.daily_store_sales
PARTITION BY sale_date
AS
WITH store_day_totals AS (
    SELECT
        sale_date,
        store_id,
        COUNT(*) AS sale_count,
        SUM(quantity) AS units_sold,
        SUM(sales_amount) AS revenue
    FROM retailpulse_gold.fact_sales
    GROUP BY sale_date, store_id
)

SELECT
    store_day_totals.sale_date,
    stores.store_name,
    stores.city,
    stores.region,
    store_day_totals.sale_count,
    store_day_totals.units_sold,
    store_day_totals.revenue,
    ROUND(store_day_totals.revenue / store_day_totals.sale_count, 2) AS average_basket_value
FROM store_day_totals
INNER JOIN retailpulse_raw.stores AS stores
    ON store_day_totals.store_id = stores.store_id;

-- Reconciliation: must return revenue_matches = true
WITH silver_revenue AS (
    SELECT SUM(sales_amount) AS total_revenue FROM retailpulse_silver.sales_events
),

gold_revenue AS (
    SELECT SUM(sales_amount) AS total_revenue FROM retailpulse_gold.fact_sales
)

SELECT
    silver_revenue.total_revenue AS silver_total_revenue,
    gold_revenue.total_revenue AS gold_total_revenue,
    silver_revenue.total_revenue = gold_revenue.total_revenue AS revenue_matches
FROM silver_revenue
CROSS JOIN gold_revenue;
