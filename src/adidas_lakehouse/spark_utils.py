from pyspark.sql import functions as F

def table_exists(spark, table_name: str) -> bool:
    return spark.catalog.tableExists(table_name)

def write_delta_overwrite(df, table_name: str) -> None:
    (df.write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(table_name))

def write_delta_append(df, table_name: str) -> None:
    (df.write.format("delta")
       .mode("append")
       .saveAsTable(table_name))

def count_rows(spark, table_name: str) -> int:
    return spark.table(table_name).count()

def normalize_text(column_name: str):
    return F.trim(F.regexp_replace(F.col(column_name), r"\s+", " "))

def numeric_string(column_name: str):
    # Remove thousands separators and currency symbols while retaining sign and decimal point.
    return F.regexp_replace(
        F.regexp_replace(F.trim(F.col(column_name)), r"[$,]", ""),
        r"\s", ""
    )
