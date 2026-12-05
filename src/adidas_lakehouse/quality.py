from pyspark.sql import functions as F

from .config import settings

def run_quality_checks(spark) -> dict:
    silver = spark.table(settings.silver_table)
    quarantine = spark.table(settings.quarantine_table)
    fact = spark.table(f"{settings.warehouse_prefix}.fact_sales")

    checks = {
        "silver_row_count": silver.count(),
        "quarantine_row_count": quarantine.count(),
        "fact_row_count": fact.count(),
        "silver_duplicate_business_keys": (
            silver.groupBy("sales_record_key").count()
                  .filter(F.col("count") > 1).count()
        ),
        "silver_null_business_keys": silver.filter(
            F.col("sales_record_key").isNull()
        ).count(),
        "silver_negative_sales": silver.filter(F.col("total_sales") < 0).count(),
        "silver_nonpositive_units": silver.filter(F.col("units_sold") <= 0).count(),
    }

    silver_totals = silver.agg(
        F.sum("total_sales").alias("sales"),
        F.sum("operating_profit").alias("profit"),
        F.sum("units_sold").alias("units")
    ).first()

    fact_totals = fact.agg(
        F.sum("total_sales").alias("sales"),
        F.sum("operating_profit").alias("profit"),
        F.sum("units_sold").alias("units")
    ).first()

    checks["silver_fact_sales_difference"] = float(
        (silver_totals.sales or 0) - (fact_totals.sales or 0)
    )
    checks["silver_fact_profit_difference"] = float(
        (silver_totals.profit or 0) - (fact_totals.profit or 0)
    )
    checks["silver_fact_units_difference"] = int(
        (silver_totals.units or 0) - (fact_totals.units or 0)
    )

    failures = [
        name for name in [
            "silver_duplicate_business_keys", "silver_null_business_keys",
            "silver_negative_sales", "silver_nonpositive_units",
            "silver_fact_sales_difference", "silver_fact_profit_difference",
            "silver_fact_units_difference"
        ] if checks[name] != 0
    ]

    print("DATA QUALITY RESULTS")
    for name, value in checks.items():
        print(f"{name}: {value}")
    if failures:
        raise ValueError(f"Data quality checks failed: {failures}")
    print("All critical data quality checks passed.")
    return checks
