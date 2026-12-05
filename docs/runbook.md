# Operational runbook

1. Confirm the CSV is in the configured landing Volume.
2. Confirm the catalog, schema and Volume exist and the job identity can read/write them.
3. Run `from adidas_lakehouse.run_pipeline import run; run(spark)`.
4. Review row counts printed for Bronze, Silver, quarantine, Gold and warehouse.
5. Run `sql/01_analytics.sql`.
6. Run `sql/02_operational_checks.sql`.
7. Investigate quarantine reasons before promoting new source files.

## Rerun behaviour
Bronze skips files whose full source path is already present. If a source file is corrected and must be reprocessed, archive/remove the prior Bronze data for that file under a controlled change process, or ingest the corrected file under a new filename. Silver, Gold and warehouse are rebuilt from the full Bronze table.

## Failure handling
The driver fails if critical warehouse reconciliation checks fail. In a scheduled deployment, configure the Databricks job to alert on failed runs and retain run logs. Add a dedicated pipeline audit table and notifications as a subsequent enhancement.
