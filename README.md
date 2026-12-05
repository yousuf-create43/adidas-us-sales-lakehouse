# Adidas US Sales Lakehouse — Databricks Free Edition

An end-to-end, modular data engineering project built with Python, PySpark, Spark SQL and Delta Lake. It ingests the supplied Adidas US Sales CSV, applies Bronze/Silver/Gold processing, quarantines invalid rows, builds a star-schema warehouse, and provides business analytics SQL.

## 1. Source data profile

Expected source columns (13):
- Retailer, Retailer ID, Invoice Date, Region, State, City, Product
- Price per Unit, Units Sold, Total Sales, Operating Profit, Operating Margin, Sales Method

The supplied extract contains 9,648 rows. Numeric measures are represented as strings in the CSV (some contain thousands separators); Operating Margin is a percentage string. Dates include values such as `21/01/2020`, so the pipeline parses `dd/MM/yyyy`.

**Grain:** one source sales-summary record. There is no transaction/order/customer identifier in this file. Profiling found repeated retailer/date/geography/product/channel combinations with different measures, and no exact duplicate source rows. Therefore, the pipeline fingerprints all normalized business attributes and measures; it does not deduplicate on the dimensional combination alone. The source retailer ID also maps to multiple retailer names, so the retailer dimension uses the ID + name combination. Do not describe this dataset as transaction-level or customer-level data.

## 2. Architecture

CSV landing -> Bronze Delta (raw strings + ingestion metadata) -> Silver Delta (typed, standardized, deduplicated, quality checked) -> Gold Delta (business aggregates) -> dimensional warehouse (fact + dimensions) -> Spark SQL analytics.

## 3. Databricks setup

1. Create a Databricks Free Edition workspace.
2. Create a GitHub repository and upload this project folder.
3. In Databricks, clone the repository using the Git folder interface, or upload the project files to Workspace.
4. Create a Unity Catalog catalog, schema and volume. Run `sql/00_create_storage.sql` after replacing the catalog/schema/volume names if needed.
5. Upload `Adidas US Sales Datasets.csv` to the volume path `/Volumes/main/adidas_sales/landing/`.
6. Open a Databricks notebook at the repository root and run:

```python
%pip install -e .
```

If prompted, restart Python. Set the Spark configuration environment variables below in the notebook before running the pipeline:

```python
import os
os.environ["ADIDAS_CATALOG"] = "main"
os.environ["ADIDAS_SCHEMA"] = "adidas_sales"
os.environ["ADIDAS_VOLUME"] = "adidas_files"
```

Then run:

```python
from adidas_lakehouse.run_pipeline import run
run(spark, dbutils)
```

If your workspace does not allow editable installation from a Git folder, add the repository `src` directory to `sys.path` in the notebook before importing.

## 4. Storage layout

The code uses Unity Catalog Volume paths:
- `/Volumes/<catalog>/<schema>/<volume>/landing/` — incoming CSV files
- `/Volumes/<catalog>/<schema>/<volume>/checkpoints/` — reserved for future streaming ingestion
- `/Volumes/<catalog>/<schema>/<volume>/exports/` — optional exports

Managed Delta tables are stored in Unity Catalog under `<catalog>.<schema>`.

## 5. Tables created

| Layer | Table | Grain |
|---|---|---|
| Bronze | bronze_sales_raw | one ingested source row, with file metadata |
| Silver | silver_sales | one validated source sales row, with exact-repeat fingerprint deduplication |
| Silver | silver_sales_quarantine | rejected source rows and rejection reasons |
| Gold | gold_sales_daily | date, retailer, product, geography, sales method |
| Gold | gold_sales_monthly | month, retailer, product, geography, sales method |
| Warehouse | dim_date | one row per calendar date |
| Warehouse | dim_retailer | one row per retailer ID/name |
| Warehouse | dim_product | one row per product |
| Warehouse | dim_geography | one row per region/state/city |
| Warehouse | dim_sales_method | one row per sales method |
| Warehouse | fact_sales | one row per source sales business key |

## 6. Data quality rules

Hard-fail / quarantine:
- Required business attributes must be present.
- Invoice Date must parse using `dd/MM/yyyy`.
- Retailer ID, Price per Unit, Units Sold, Total Sales and Operating Profit must parse.
- Units Sold must be greater than zero.
- Price, sales and operating profit cannot be negative.
- Operating Margin must parse to a percentage between 0 and 100.

Important: `Total Sales` is not forced to equal `Price per Unit * Units Sold`. The supplied file contains records where this arithmetic does not reconcile, so the pipeline preserves the source measures and surfaces reconciliation as a diagnostic rather than silently overwriting source revenue.

## 7. Idempotency and incremental behaviour

- Bronze ingestion tracks `source_file` and skips files already ingested.
- Silver, Gold and warehouse tables are deterministic full rebuilds from Bronze for this compact historical dataset. Re-running produces the same logical results and avoids duplicate output.
- This is a batch file-ingestion pattern, not a streaming pipeline. Auto Loader/Structured Streaming can be a future extension if the workspace features and quotas support it.

## 8. Run and validate

Run the pipeline, then execute SQL in `sql/01_analytics.sql`. Compare:
- Bronze ingested count
- Silver accepted + quarantine counts
- Gold totals against Silver totals
- Fact table totals against Silver totals

## 9. Resume description (use only after you have run and validated it)

**Adidas US Sales Lakehouse | Databricks, PySpark, Python, Spark SQL, Delta Lake**
- Built a modular Bronze–Silver–Gold ETL pipeline on Databricks using PySpark and Delta Lake to ingest and transform 9.6K+ Adidas US sales records.
- Implemented schema enforcement, type standardization, deterministic deduplication, data quality validation, quarantine handling and ingestion audit metadata.
- Designed a dimensional warehouse with fact and dimension tables using a star schema and generated business KPIs with Spark SQL.
- Added idempotent file ingestion, reproducible downstream rebuilds and reconciliation checks.

Do not claim production deployment, orchestration, streaming, SCD Type 2, CI/CD or performance improvements unless you separately implement and demonstrate them.
