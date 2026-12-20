-- Singular test: returns a row (= test fails) if fact revenue differs from staging revenue
WITH staging_revenue AS (
    SELECT SUM(sales_amount) AS total_revenue FROM {{ ref('stg_sales_events') }}
),

fact_revenue AS (
    SELECT SUM(sales_amount) AS total_revenue FROM {{ ref('fct_sales') }}
)

SELECT
    staging_revenue.total_revenue AS staging_total_revenue,
    fact_revenue.total_revenue AS fact_total_revenue
FROM staging_revenue
CROSS JOIN fact_revenue
WHERE staging_revenue.total_revenue <> fact_revenue.total_revenue
