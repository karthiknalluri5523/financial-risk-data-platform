"""Spark session factory with Delta Lake configured."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

# Pin to loopback for local macOS dev; harmless on Databricks (env vars ignored there)
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ.setdefault("SPARK_DRIVER_HOST", "127.0.0.1")


def get_spark(app_name: str = "financial-risk-platform") -> SparkSession:
    """Build a Spark session with Delta Lake support.

    Works both locally (for tests) and inside Databricks (where the active
    session is reused).
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.2.0",
        )
    )
    return builder.getOrCreate()
