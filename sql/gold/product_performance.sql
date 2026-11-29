SELECT
    product_id,
    product_name,
    category,
    COUNT(DISTINCT order_id) AS completed_orders,
    SUM(quantity) AS units_sold,
    ROUND(SUM(line_revenue), 2) AS gross_revenue
FROM fact_order_items
WHERE order_status = 'COMPLETED'
GROUP BY product_id, product_name, category
