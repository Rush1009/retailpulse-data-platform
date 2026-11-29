SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.city,
    COUNT(DISTINCT CASE WHEN f.order_status = 'COMPLETED' THEN f.order_id END) AS completed_orders,
    ROUND(SUM(CASE WHEN f.order_status = 'COMPLETED' THEN f.line_revenue ELSE 0 END), 2) AS lifetime_revenue,
    MAX(CASE WHEN f.order_status = 'COMPLETED' THEN CAST(f.order_ts AS DATE) END) AS last_completed_order_date
FROM silver_customers c
LEFT JOIN fact_order_items f ON c.customer_id = f.customer_id
GROUP BY c.customer_id, c.full_name, c.email, c.city
