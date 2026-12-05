-- Duplicate fact grain check (expected zero)
SELECT sales_record_key, COUNT(*) AS row_count
FROM fact_sales
GROUP BY sales_record_key
HAVING COUNT(*) > 1;

-- Null foreign key checks (expected zero)
SELECT COUNT(*) AS invalid_fact_keys
FROM fact_sales
WHERE date_key IS NULL
   OR retailer_key IS NULL
   OR product_key IS NULL
   OR geography_key IS NULL
   OR sales_method_key IS NULL;

-- Inspect Delta table history
DESCRIBE HISTORY fact_sales;
DESCRIBE DETAIL fact_sales;
