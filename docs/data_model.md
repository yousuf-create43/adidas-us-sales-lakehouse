# Dimensional model

## Declared fact grain
One row per deduplicated source sales-summary record identified by:
one source sales-summary record. A deterministic `sales_record_key` fingerprints all normalized attributes and measures. The dimension combination alone is not unique in this dataset.

The source has no order ID, customer ID, transaction ID or store ID. The model therefore does not manufacture those entities.

## Fact table: fact_sales
- sales_record_key (deterministic record fingerprint; not a source transaction ID)
- date_key -> dim_date
- retailer_key -> dim_retailer
- product_key -> dim_product
- geography_key -> dim_geography
- sales_method_key -> dim_sales_method
- price_per_unit, units_sold, total_sales, operating_profit, operating_margin

## Dimensions
- dim_date: calendar attributes
- dim_retailer: retailer identifier and name. The source retailer ID maps to multiple retailer names, so the dimension key uses the retailer ID + retailer name combination rather than assuming the ID is unique.
- dim_product: product category
- dim_geography: region/state/city
- dim_sales_method: In-store, Outlet, Online, etc.

## Slowly changing dimensions
This source is a single historical extract, not a sequence of dimension snapshots with effective dates. SCD Type 2 cannot be meaningfully demonstrated from the available fields alone. If a future source provides retailer/product attribute history, implement effective_from, effective_to, is_current and change detection.
