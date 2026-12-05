-- Run once in a Databricks SQL editor.
-- Change catalog/schema/volume names if your workspace uses different names.
CREATE CATALOG IF NOT EXISTS main;
CREATE SCHEMA IF NOT EXISTS main.adidas_sales;
CREATE VOLUME IF NOT EXISTS main.adidas_sales.adidas_files;

-- Upload the CSV to:
-- /Volumes/main/adidas_sales/adidas_files/landing/Adidas US Sales Datasets.csv
