"""Glue job: one bronze day -> MERGE into the silver Iceberg table.

Arguments (Glue passes them as --NAME value): LAKE_BUCKET, DATE_RECEIVED, BRONZE_PREFIX, DATABASE,
TABLE, LOCATION_PREFIX, COMPONENTS_KEY. Terraform sets all but DATE_RECEIVED, which each run passes.

Idempotent: unchanged rows are filtered out before the MERGE, so rerunning a day writes nothing.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, date, datetime

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark import SparkConf
from pyspark.context import SparkContext

from common.logs import get_logger
from common.storage import S3Storage
from ingest import bronze
from transform import silver

log = get_logger("silver")
ARGS = [
    "LAKE_BUCKET", "DATE_RECEIVED", "BRONZE_PREFIX", "DATABASE", "TABLE", "LOCATION_PREFIX", "COMPONENTS_KEY",
]  # fmt: skip


def spark_session(bucket: str, location_prefix: str):
    """Iceberg + Glue Data Catalog, configured as the Glue docs describe (set via SparkConf)."""
    conf = SparkConf()
    conf.set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
    conf.set("spark.sql.catalog.glue_catalog.warehouse", f"s3://{bucket}/{location_prefix}")
    conf.set("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    return GlueContext(SparkContext.getOrCreate(conf=conf)).spark_session


def main() -> None:
    args = getResolvedOptions(sys.argv, ARGS)
    bucket, day = args["LAKE_BUCKET"], date.fromisoformat(args["DATE_RECEIVED"])
    storage = S3Storage(bucket)

    prefix = bronze.day_prefix(args["BRONZE_PREFIX"], day)
    if prefix + bronze.MANIFEST_FILE not in storage.list_keys(prefix):
        raise RuntimeError(f"No complete bronze day at s3://{bucket}/{prefix} (manifest missing)")
    bronze_rows = bronze.decode_jsonl_gz(storage.get(prefix + bronze.DATA_FILE))
    cmap = silver.ComponentMap.from_config(json.loads(storage.get(args["COMPONENTS_KEY"])))
    records, unmapped = silver.build_silver_rows(bronze_rows, cmap, ingested_at=datetime.now(UTC))
    if unmapped:
        log.warning("Components not in components.yaml (mapped to fallback)", extra={"names": dict(unmapped)})

    spark = spark_session(bucket, args["LOCATION_PREFIX"])
    table = f"glue_catalog.{args['DATABASE']}.{args['TABLE']}"
    location = f"s3://{bucket}/{args['LOCATION_PREFIX']}{args['TABLE']}"
    spark.sql(silver.create_table_sql(table, location))

    summary = {"date_received": day.isoformat(), "bronze_rows": len(bronze_rows), "complaints": len(records)}
    if not records:
        log.warning("Bronze day is empty; nothing to merge", extra=summary)
        return

    to_frame(spark, records).createOrReplaceTempView("incoming")
    changed_sql = silver.changed_rows_sql(table, "incoming")
    changed_ids = {row.complaint_id for row in spark.sql(changed_sql).select("complaint_id").collect()}
    summary["new_or_changed"] = len(changed_ids)
    if not changed_ids:
        log.info("Silver already up to date for this day; MERGE skipped", extra=summary)
        return

    # The MERGE source is built from the in-memory rows, not from the query above. Spark 4.1 can't plan
    # a MERGE whose source view also reads the target table ("No plan for TableReference ...").
    changed = [r for r in records if r["complaint_id"] in changed_ids]
    to_frame(spark, changed).createOrReplaceTempView("changed")
    spark.sql(silver.merge_sql(table, "changed"))
    log.info("Silver MERGE done", extra=summary)


def to_frame(spark, records):
    return spark.createDataFrame([silver.as_tuple(r) for r in records], schema=silver.schema_ddl())


if __name__ == "__main__":
    main()
