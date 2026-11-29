SELECT
    CAST(order_ts AS DATE) AS order_date,
    category,
    city,
    COUNT(DISTINCT order_id) AS completed_orders,
    SUM(quantity) AS units_sold,
    ROUND(SUM(line_revenue), 2) AS gross_revenue,
    ROUND(SUM(line_revenue) / COUNT(DISTINCT order_id), 2) AS average_order_value
FROM fact_order_items
WHERE order_status = 'COMPLETED'
GROUP BY CAST(order_ts AS DATE), category, city
