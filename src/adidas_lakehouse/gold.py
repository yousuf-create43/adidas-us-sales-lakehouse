from pyspark.sql import functions as F

from .config import settings
from .spark_utils import write_delta_overwrite

GROUP_COLUMNS = [
    "invoice_date", "retailer_id", "retailer", "region",
    "state", "city", "product", "sales_method"
]

def build_gold(spark) -> tuple[int, int]:
    silver = spark.table(settings.silver_table)

    daily = (
        silver.groupBy(*GROUP_COLUMNS)
        .agg(
            F.sum("units_sold").alias("units_sold"),
            F.sum("total_sales").alias("total_sales"),
            F.sum("operating_profit").alias("operating_profit"),
            F.avg("operating_margin").alias("avg_source_operating_margin"),
            F.count("*").alias("source_record_count")
        )
        .withColumn(
            "calculated_operating_margin",
            F.when(F.col("total_sales") != 0,
                   F.col("operating_profit") / F.col("total_sales"))
        )
        .withColumn("gold_updated_timestamp", F.current_timestamp())
    )

    monthly = (
        daily.withColumn("sales_month", F.date_trunc("month", "invoice_date").cast("date"))
        .groupBy(
            "sales_month", "retailer_id", "retailer", "region",
            "state", "city", "product", "sales_method"
        )
        .agg(
            F.sum("units_sold").alias("units_sold"),
            F.sum("total_sales").alias("total_sales"),
            F.sum("operating_profit").alias("operating_profit"),
            F.sum("source_record_count").alias("source_record_count")
        )
        .withColumn(
            "calculated_operating_margin",
            F.when(F.col("total_sales") != 0,
                   F.col("operating_profit") / F.col("total_sales"))
        )
        .withColumn("gold_updated_timestamp", F.current_timestamp())
    )

    write_delta_overwrite(daily, settings.gold_daily_table)
    write_delta_overwrite(monthly, settings.gold_monthly_table)

    daily_count, monthly_count = daily.count(), monthly.count()
    print(f"Gold: daily rows={daily_count:,}; monthly rows={monthly_count:,}")
    return daily_count, monthly_count
