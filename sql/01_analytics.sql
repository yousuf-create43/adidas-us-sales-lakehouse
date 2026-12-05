-- Run after the Python pipeline has created the tables.
USE CATALOG main;
USE SCHEMA adidas_sales;

-- 1. Overall business KPIs
SELECT
    SUM(total_sales) AS total_revenue,
    SUM(operating_profit) AS total_operating_profit,
    SUM(units_sold) AS total_units_sold,
    SUM(operating_profit) / NULLIF(SUM(total_sales), 0) AS weighted_operating_margin
FROM fact_sales;

-- 2. Monthly revenue and profit trend
SELECT
    d.year,
    d.month,
    d.month_name,
    SUM(f.total_sales) AS revenue,
    SUM(f.operating_profit) AS operating_profit
FROM fact_sales f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;

-- 3. Top 10 products by revenue
SELECT p.product, SUM(f.total_sales) AS revenue
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
GROUP BY p.product
ORDER BY revenue DESC
LIMIT 10;

-- 4. Regional performance
SELECT g.region, SUM(f.total_sales) AS revenue,
       SUM(f.operating_profit) AS operating_profit,
       SUM(f.units_sold) AS units_sold
FROM fact_sales f
JOIN dim_geography g ON f.geography_key = g.geography_key
GROUP BY g.region
ORDER BY revenue DESC;

-- 5. Retailer performance
SELECT r.retailer, SUM(f.total_sales) AS revenue,
       SUM(f.operating_profit) AS operating_profit
FROM fact_sales f
JOIN dim_retailer r ON f.retailer_key = r.retailer_key
GROUP BY r.retailer
ORDER BY revenue DESC;

-- 6. Sales channel contribution
SELECT m.sales_method,
       SUM(f.total_sales) AS revenue,
       SUM(f.total_sales) / SUM(SUM(f.total_sales)) OVER () AS revenue_share
FROM fact_sales f
JOIN dim_sales_method m ON f.sales_method_key = m.sales_method_key
GROUP BY m.sales_method
ORDER BY revenue DESC;

-- 7. State and city ranking
SELECT g.state, g.city, SUM(f.total_sales) AS revenue,
       DENSE_RANK() OVER (ORDER BY SUM(f.total_sales) DESC) AS revenue_rank
FROM fact_sales f
JOIN dim_geography g ON f.geography_key = g.geography_key
GROUP BY g.state, g.city
ORDER BY revenue_rank;

-- 8. Product profitability
SELECT p.product,
       SUM(f.total_sales) AS revenue,
       SUM(f.operating_profit) AS operating_profit,
       SUM(f.operating_profit) / NULLIF(SUM(f.total_sales), 0) AS profit_margin
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
GROUP BY p.product
ORDER BY profit_margin DESC;

-- 9. Data reconciliation: source accepted rows versus fact table
SELECT
  (SELECT COUNT(*) FROM silver_sales) AS silver_count,
  (SELECT COUNT(*) FROM fact_sales) AS fact_count,
  (SELECT SUM(total_sales) FROM silver_sales) AS silver_revenue,
  (SELECT SUM(total_sales) FROM fact_sales) AS fact_revenue;

-- 10. Quarantine investigation
SELECT dq_rejection_reason, COUNT(*) AS rejected_rows
FROM silver_sales_quarantine
GROUP BY dq_rejection_reason
ORDER BY rejected_rows DESC;
