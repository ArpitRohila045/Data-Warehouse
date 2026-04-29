
-- Row counts for all 4 Gold tables
SELECT 'dim_date'      AS tbl, COUNT(*) AS rows FROM gold.dim_date
UNION ALL
SELECT 'dim_customers', COUNT(*) FROM gold.dim_customers
UNION ALL
SELECT 'dim_products',  COUNT(*) FROM gold.dim_products
UNION ALL
SELECT 'fact_sales',    COUNT(*) FROM gold.fact_sales;

-- Quick sanity: total revenue and profit by product category
SELECT
    p.category,
    COUNT(*)                        AS total_orders,
    SUM(f.quantity)                 AS total_units_sold,
    SUM(f.sales_amount)             AS total_revenue,
    SUM(f.profit)                   AS total_profit,
    ROUND(
        SUM(f.profit) * 100.0 /
        NULLIF(SUM(f.sales_amount), 0), 2
    )                               AS profit_margin_pct
FROM gold.fact_sales        f
JOIN gold.dim_products      p ON f.product_key   = p.product_key
JOIN gold.dim_customers     c ON f.customer_key  = c.customer_key
JOIN gold.dim_date          d ON f.order_date_key = d.date_key
GROUP BY p.category
ORDER BY total_revenue DESC;

-- Sales by country and year
SELECT
    c.country,
    d.year,
    SUM(f.sales_amount)     AS revenue,
    COUNT(DISTINCT f.order_number) AS orders
FROM gold.fact_sales f
JOIN gold.dim_customers c ON f.customer_key  = c.customer_key
JOIN gold.dim_date      d ON f.order_date_key = d.date_key
GROUP BY c.country, d.year;