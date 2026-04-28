"""Silver -> Gold aggregations for risk reporting.

Produces three gold tables:
  - daily_transaction_summary  (per account, per day)
  - high_risk_transactions     (flagged via risk_score > threshold)
  - currency_exposure          (FX exposure rolled up by desk)
"""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logging_config import get_logger
from src.utils.spark_session import get_spark

log = get_logger(__name__)

HIGH_RISK_THRESHOLD = 0.8


def daily_summary(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("account_id", F.to_date("transaction_ts").alias("txn_date"))
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_amount"),
            F.max("amount").alias("max_amount"),
        )
        .orderBy("txn_date", "account_id")
    )


def high_risk(silver: DataFrame) -> DataFrame:
    return silver.filter(F.col("risk_score") >= HIGH_RISK_THRESHOLD).select(
        "transaction_id",
        "account_id",
        "amount",
        "currency",
        "risk_score",
        "transaction_ts",
    )


def currency_exposure(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("desk_id", "currency")
        .agg(
            F.sum("amount").alias("net_exposure"),
            F.count("*").alias("txn_count"),
        )
        .orderBy(F.col("net_exposure").desc())
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver", required=True, help="Silver Delta path")
    parser.add_argument("--gold-base", required=True, help="Base path for gold tables")
    args = parser.parse_args()

    spark = get_spark("silver-to-gold-risk")
    silver = spark.read.format("delta").load(args.silver)

    for name, df in {
        "daily_transaction_summary": daily_summary(silver),
        "high_risk_transactions": high_risk(silver),
        "currency_exposure": currency_exposure(silver),
    }.items():
        path = f"{args.gold_base}/{name}"
        df.write.format("delta").mode("overwrite").save(path)
        log.info("Wrote gold table %s -> %s (%d rows)", name, path, df.count())


if __name__ == "__main__":
    main()
