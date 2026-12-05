from datetime import datetime, timezone

from .config import settings
from .bronze import ingest_bronze
from .silver import transform_silver
from .gold import build_gold
from .warehouse import build_warehouse
from .quality import run_quality_checks

def run(spark, dbutils) -> None:
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    print(f"Starting Adidas Lakehouse pipeline. run_id={run_id}")
    print(f"Target schema: {settings.catalog}.{settings.schema}")

    # Unity Catalog schema must exist before managed Delta tables are written.
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {settings.catalog}.{settings.schema}")

    ingest_bronze(spark, dbutils)
    accepted, rejected = transform_silver(spark)
    build_gold(spark)
    build_warehouse(spark)
    checks = run_quality_checks(spark)

    print({
        "run_id": run_id,
        "silver_accepted": accepted,
        "quarantined": rejected,
        "quality_checks": checks,
        "status": "SUCCESS"
    })
