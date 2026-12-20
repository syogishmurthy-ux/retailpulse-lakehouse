-- Queries for the RetailPulse AI/BI dashboard. Build it in Databricks: Dashboards → Create dashboard →
-- Data tab → add each query below as a dataset → Canvas tab → add a visual per dataset.
-- Replace retailpulse_dev with your catalog if needed.

-- 1. Revenue trend by region (line chart: x = calendar_date, y = revenue, color = region)
SELECT
    calendar_date,
    region,
    SUM(revenue) AS revenue
FROM retailpulse_dev.gold.daily_store_sales
GROUP BY calendar_date, region;

-- 2. Top 10 stores by revenue, last 7 days (bar chart)
WITH last_seven_days AS (
    SELECT store_name, revenue
    FROM retailpulse_dev.gold.daily_store_sales
    WHERE calendar_date >= current_date() - INTERVAL 7 DAYS
)
SELECT
    store_name,
    SUM(revenue) AS revenue
FROM last_seven_days
GROUP BY store_name
ORDER BY revenue DESC
LIMIT 10;

-- 3. Supplier on-time percentage (bar chart, sorted ascending: worst suppliers first)
SELECT
    supplier_name,
    on_time_percentage,
    delivered_shipment_count
FROM retailpulse_dev.gold.supplier_delivery_performance
ORDER BY on_time_percentage;

-- 4. Stockout risk (counter per risk band + table of HIGH rows)
SELECT
    stockout_risk,
    COUNT(*) AS store_product_count
FROM retailpulse_dev.gold.inventory_stockout_risk
GROUP BY stockout_risk;

-- 5. Data health (table): latest result of every contract check
WITH latest_run AS (
    SELECT MAX(run_id) AS run_id FROM retailpulse_dev.ops.data_quality_results
)
SELECT
    data_quality_results.dataset,
    data_quality_results.check_name,
    data_quality_results.severity,
    data_quality_results.passed,
    data_quality_results.observed
FROM retailpulse_dev.ops.data_quality_results AS data_quality_results
INNER JOIN latest_run
    ON data_quality_results.run_id = latest_run.run_id
ORDER BY data_quality_results.passed, data_quality_results.severity;
