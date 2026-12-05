from pyspark.sql import functions as F

from .config import settings
from .spark_utils import write_delta_overwrite

P = settings.warehouse_prefix

def build_warehouse(spark) -> dict:
    silver = spark.table(settings.silver_table)

    # Dimensions use deterministic SHA-256 natural-key hashes as surrogate keys.
    dim_retailer = (
        silver.select("retailer_id", "retailer").distinct()
        .withColumn(
            "retailer_key",
            F.sha2(F.concat_ws("||", F.col("retailer_id").cast("string"), F.col("retailer")), 256)
        )
        .select("retailer_key", "retailer_id", "retailer")
    )

    dim_product = (
        silver.select("product").distinct()
        .withColumn("product_key", F.sha2(F.col("product"), 256))
        .select("product_key", "product")
    )

    dim_geography = (
        silver.select("region", "state", "city").distinct()
        .withColumn(
            "geography_key",
            F.sha2(F.concat_ws("||", "region", "state", "city"), 256)
        )
        .select("geography_key", "region", "state", "city")
    )

    dim_sales_method = (
        silver.select("sales_method").distinct()
        .withColumn("sales_method_key", F.sha2(F.col("sales_method"), 256))
        .select("sales_method_key", "sales_method")
    )

    date_bounds = silver.agg(
        F.min("invoice_date").alias("min_date"),
        F.max("invoice_date").alias("max_date")
    ).first()

    dim_date = (
        spark.sql(
            f"SELECT explode(sequence(to_date('{date_bounds.min_date}'), "
            f"to_date('{date_bounds.max_date}'), interval 1 day)) AS full_date"
        )
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("day_of_week", F.date_format("full_date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin([1, 7]))
        .select("date_key", "full_date", "year", "quarter", "month",
                "month_name", "day", "day_of_week", "is_weekend")
    )

    fact = (
        silver
        .withColumn("date_key", F.date_format("invoice_date", "yyyyMMdd").cast("int"))
        .withColumn(
            "retailer_key",
            F.sha2(F.concat_ws("||", F.col("retailer_id").cast("string"), F.col("retailer")), 256)
        )
        .withColumn("product_key", F.sha2(F.col("product"), 256))
        .withColumn("geography_key", F.sha2(
            F.concat_ws("||", "region", "state", "city"), 256
        ))
        .withColumn("sales_method_key", F.sha2(F.col("sales_method"), 256))
        .select(
            "sales_record_key", "date_key", "retailer_key", "product_key",
            "geography_key", "sales_method_key", "price_per_unit", "units_sold",
            "total_sales", "operating_profit", "operating_margin",
            "source_file", "ingestion_timestamp"
        )
    )

    tables = {
        "dim_date": dim_date,
        "dim_retailer": dim_retailer,
        "dim_product": dim_product,
        "dim_geography": dim_geography,
        "dim_sales_method": dim_sales_method,
        "fact_sales": fact
    }

    for name, df in tables.items():
        write_delta_overwrite(df, f"{P}.{name}")

    counts = {name: df.count() for name, df in tables.items()}
    print("Warehouse table counts:", counts)
    return counts
