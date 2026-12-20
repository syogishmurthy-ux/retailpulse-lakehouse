-- Revenue per store per day
WITH store_day_totals AS (
    SELECT
        sale_date,
        store_id,
        COUNT(*) AS sale_count,
        SUM(quantity) AS units_sold,
        SUM(sales_amount) AS revenue
    FROM {{ ref('fct_sales') }}
    GROUP BY sale_date, store_id
)

SELECT
    store_day_totals.sale_date,
    dim_store.store_name,
    dim_store.city,
    dim_store.region,
    store_day_totals.sale_count,
    store_day_totals.units_sold,
    store_day_totals.revenue,
    ROUND(store_day_totals.revenue / store_day_totals.sale_count, 2) AS average_basket_value
FROM store_day_totals
INNER JOIN {{ ref('dim_store') }} AS dim_store
    ON store_day_totals.store_id = dim_store.store_id
