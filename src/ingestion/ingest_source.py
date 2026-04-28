"""Generic source-to-bronze ingestion job.

Called by Azure Data Factory once per source system. Reads the source
(JDBC, REST, blob, or file system), writes to the bronze Delta table
with full audit columns, and registers metadata in Unity Catalog.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.utils.logging_config import get_logger
from src.utils.spark_session import get_spark

log = get_logger(__name__)


def load_source_config(path: str, source: str) -> dict:
    with open(path) as f:
        cfg = yaml.safe_load(f)
    if source not in cfg["sources"]:
        raise KeyError(f"Source '{source}' not found in {path}")
    return cfg["sources"][source]


def read_source(spark: SparkSession, source_cfg: dict) -> DataFrame:
    kind = source_cfg["type"]
    if kind == "jdbc":
        return (
            spark.read.format("jdbc")
            .option("url", source_cfg["url"])
            .option("dbtable", source_cfg["table"])
            .option("user", source_cfg["user"])
            .option("password", source_cfg["password"])
            .load()
        )
    if kind == "parquet":
        return spark.read.parquet(source_cfg["path"])
    if kind == "csv":
        return (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(source_cfg["path"])
        )
    raise ValueError(f"Unsupported source type: {kind}")


def add_audit_columns(df: DataFrame, source: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.lit(datetime.now(timezone.utc)))
        .withColumn("_source_system", F.lit(source))
        .withColumn("_record_hash", F.sha2(F.concat_ws("||", *df.columns), 256))
    )


def write_bronze(df: DataFrame, target_path: str) -> None:
    (
        df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(target_path)
    )
    log.info("Wrote %d rows to %s", df.count(), target_path)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, help="Source key from config/sources.yaml")
    parser.add_argument("--config", default="config/sources.yaml")
    parser.add_argument("--target", required=True, help="Bronze Delta path")
    args = parser.parse_args()

    spark = get_spark(f"ingest-{args.source}")
    cfg = load_source_config(args.config, args.source)

    df = read_source(spark, cfg)
    df = add_audit_columns(df, args.source)
    write_bronze(df, args.target)


if __name__ == "__main__":
    main()
