from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from delta.tables import DeltaTable

from .config import settings
from .spark_utils import table_exists, write_delta_append

SOURCE_COLUMNS = [
    "Retailer", "Retailer ID", "Invoice Date", "Region", "State", "City",
    "Product", "Price per Unit", "Units Sold", "Total Sales",
    "Operating Profit", "Operating Margin", "Sales Method"
]

RAW_SCHEMA = StructType([StructField(c, StringType(), True) for c in SOURCE_COLUMNS])

def ingest_bronze(spark, dbutils) -> int:
    """
    Batch ingestion of previously unseen CSV files.
    Bronze intentionally preserves source values as strings.
    """
    files = [
        f.path for f in dbutils.fs.ls(settings.landing_path)
        if f.path.lower().endswith(".csv")
    ]
    if not files:
        raise FileNotFoundError(
            f"No CSV files found in {settings.landing_path}. Upload the Adidas CSV first."
        )

    if table_exists(spark, settings.bronze_table):
        existing = {
            r["source_file"]
            for r in spark.table(settings.bronze_table)
                         .select("source_file").distinct().collect()
        }
    else:
        existing = set()

    new_files = [path for path in files if path not in existing]
    if not new_files:
        print("Bronze: no new files detected; ingestion skipped.")
        return 0

    source_df = (
        spark.read
             .option("header", True)
             .option("mode", "PERMISSIVE")
             .schema(RAW_SCHEMA)
             .csv(new_files)
    )

    bronze_df = (
        source_df
        .withColumn("source_file", F.input_file_name())
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("ingestion_date", F.current_date())
        .withColumn("source_system", F.lit("adidas_us_sales_csv"))
        .withColumn("record_hash", F.sha2(
            F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("∅")) for c in SOURCE_COLUMNS]),
            256
        ))
    )

    write_delta_append(bronze_df, settings.bronze_table)
    rows = bronze_df.count()
    print(f"Bronze: appended {rows:,} rows from {len(new_files)} new file(s).")
    return rows
