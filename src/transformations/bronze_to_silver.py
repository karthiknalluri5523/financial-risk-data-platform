"""Bronze -> Silver transformation for financial transactions.

Cleans, deduplicates, masks PII, and conforms to the silver schema.
Uses Delta Lake MERGE INTO for idempotent upserts on (transaction_id, source_system).
"""
from __future__ import annotations

import argparse

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.utils.logging_config import get_logger
from src.utils.spark_session import get_spark

log = get_logger(__name__)

PII_COLUMNS = ["account_holder_name", "ssn", "email"]


def clean(df: DataFrame) -> DataFrame:
    """Standardize types, trim strings, drop obviously-bad rows."""
    return (
        df.withColumn("transaction_id", F.trim(F.col("transaction_id")))
        .withColumn("amount", F.col("amount").cast(DecimalType(18, 2)))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("transaction_ts", F.to_timestamp("transaction_ts"))
        .filter(F.col("transaction_id").isNotNull())
        .filter(F.col("amount").isNotNull())
    )


def mask_pii(df: DataFrame) -> DataFrame:
    """Hash PII columns deterministically with SHA-256."""
    for col in PII_COLUMNS:
        if col in df.columns:
            df = df.withColumn(col, F.sha2(F.col(col).cast("string"), 256))
    return df


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep latest row per (transaction_id, source_system)."""
    window = (
        df.groupBy("transaction_id", "_source_system")
        .agg(F.max("_ingested_at").alias("_ingested_at"))
    )
    return df.join(window, ["transaction_id", "_source_system", "_ingested_at"], "inner")


def upsert_silver(df: DataFrame, target_path: str) -> None:
    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, target_path):
        df.write.format("delta").mode("overwrite").save(target_path)
        log.info("Created silver table at %s with %d rows", target_path, df.count())
        return

    silver = DeltaTable.forPath(spark, target_path)
    (
        silver.alias("t")
        .merge(
            df.alias("s"),
            "t.transaction_id = s.transaction_id AND t.`_source_system` = s.`_source_system`",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    log.info("Upserted into silver table at %s", target_path)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Bronze Delta path")
    parser.add_argument("--output", required=True, help="Silver Delta path")
    args = parser.parse_args()

    spark = get_spark("bronze-to-silver-transactions")
    bronze = spark.read.format("delta").load(args.input)
    silver = deduplicate(mask_pii(clean(bronze)))
    upsert_silver(silver, args.output)


if __name__ == "__main__":
    main()
