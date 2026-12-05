from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .config import settings
from .spark_utils import write_delta_overwrite, normalize_text

def transform_silver(spark) -> tuple[int, int]:
    """
    Standardize source fields, parse types, deduplicate and quarantine invalid rows.
    Silver is rebuilt from Bronze to make historical reruns deterministic.
    """
    raw = spark.table(settings.bronze_table)

    typed = (
        raw
        .withColumn("retailer", normalize_text("Retailer"))
        .withColumn("retailer_id", F.expr("try_cast(`Retailer ID` as BIGINT)"))
        .withColumn("invoice_date", F.to_date(F.trim(F.col("Invoice Date")), "dd/MM/yyyy"))
        .withColumn("region", normalize_text("Region"))
        .withColumn("state", normalize_text("State"))
        .withColumn("city", normalize_text("City"))
        .withColumn("product", normalize_text("Product"))
        .withColumn("price_per_unit", F.expr(
            "try_cast(regexp_replace(regexp_replace(trim(`Price per Unit`), '[$,]', ''), '\\\\s', '') as DECIMAL(18,2))"
        ))
        .withColumn("units_sold", F.expr(
            "try_cast(regexp_replace(regexp_replace(trim(`Units Sold`), '[$,]', ''), '\\\\s', '') as BIGINT)"
        ))
        .withColumn("total_sales", F.expr(
            "try_cast(regexp_replace(regexp_replace(trim(`Total Sales`), '[$,]', ''), '\\\\s', '') as DECIMAL(20,2))"
        ))
        .withColumn("operating_profit", F.expr(
            "try_cast(regexp_replace(regexp_replace(trim(`Operating Profit`), '[$,]', ''), '\\\\s', '') as DECIMAL(20,2))"
        ))
        .withColumn("operating_margin", F.expr(
            "try_cast(regexp_replace(trim(`Operating Margin`), '%', '') as DECIMAL(8,4)) / 100"
        ))
        .withColumn("sales_method", F.initcap(normalize_text("Sales Method")))
    )

    required_checks = [
        F.col("retailer").isNotNull() & (F.length("retailer") > 0),
        F.col("retailer_id").isNotNull(),
        F.col("invoice_date").isNotNull(),
        F.col("region").isNotNull() & (F.length("region") > 0),
        F.col("state").isNotNull() & (F.length("state") > 0),
        F.col("city").isNotNull() & (F.length("city") > 0),
        F.col("product").isNotNull() & (F.length("product") > 0),
        F.col("price_per_unit").isNotNull(),
        F.col("units_sold").isNotNull(),
        F.col("total_sales").isNotNull(),
        F.col("operating_profit").isNotNull(),
        F.col("operating_margin").isNotNull(),
        F.col("sales_method").isNotNull() & (F.length("sales_method") > 0),
        F.col("units_sold") > 0,
        F.col("price_per_unit") >= 0,
        F.col("total_sales") >= 0,
        F.col("operating_profit") >= 0,
        (F.col("operating_margin") >= 0) & (F.col("operating_margin") <= 1)
    ]

    reason = F.concat_ws(
        "; ",
        *[
            F.when(~check, F.lit(label))
            for check, label in zip(required_checks, [
                "missing_retailer", "invalid_retailer_id", "invalid_invoice_date",
                "missing_region", "missing_state", "missing_city", "missing_product",
                "invalid_price_per_unit", "invalid_units_sold", "invalid_total_sales",
                "invalid_operating_profit", "invalid_operating_margin", "missing_sales_method",
                "units_sold_not_positive", "negative_price_per_unit", "negative_total_sales",
                "negative_operating_profit", "operating_margin_out_of_range"
            ])
        ]
    )

    checked = typed.withColumn("dq_rejection_reason", reason)

    # No transaction ID exists. Build a deterministic fingerprint from ALL
    # normalized business attributes and measures; do not deduplicate on dimensions
    # alone because multiple legitimate source rows can share those dimensions.
    fingerprint_columns = [
        "retailer", "retailer_id", "invoice_date", "region", "state", "city",
        "product", "price_per_unit", "units_sold", "total_sales",
        "operating_profit", "operating_margin", "sales_method"
    ]
    checked = checked.withColumn(
        "sales_record_key",
        F.sha2(F.concat_ws("||", *[
            F.coalesce(F.col(c).cast("string"), F.lit("∅"))
            for c in fingerprint_columns
        ]), 256)
    )

    valid = checked.filter(F.col("dq_rejection_reason") == "")
    invalid = checked.filter(F.col("dq_rejection_reason") != "")

    # Remove exact business-record repeats only; keep distinct measures even when
    # retailer/date/product/geography/channel are identical.
    dedupe_window = Window.partitionBy("sales_record_key").orderBy(
        F.col("ingestion_timestamp").desc(), F.col("source_file").desc()
    )
    valid = (
        valid.withColumn("_row_num", F.row_number().over(dedupe_window))
             .filter(F.col("_row_num") == 1)
             .drop("_row_num", "dq_rejection_reason")
             .withColumn("silver_processed_timestamp", F.current_timestamp())
    )

    invalid = invalid.withColumn(
        "quarantine_timestamp", F.current_timestamp()
    )

    silver_columns = [
        "sales_record_key", "retailer", "retailer_id", "invoice_date",
        "region", "state", "city", "product", "price_per_unit", "units_sold",
        "total_sales", "operating_profit", "operating_margin", "sales_method",
        "source_file", "source_system", "record_hash", "ingestion_timestamp",
        "ingestion_date", "silver_processed_timestamp"
    ]

    write_delta_overwrite(valid.select(*silver_columns), settings.silver_table)
    write_delta_overwrite(invalid, settings.quarantine_table)

    accepted_count = valid.count()
    rejected_count = invalid.count()
    print(f"Silver: accepted={accepted_count:,}; quarantined={rejected_count:,}")
    return accepted_count, rejected_count
