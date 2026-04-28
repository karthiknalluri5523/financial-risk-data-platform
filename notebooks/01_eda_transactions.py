# Databricks notebook source
# MAGIC %md
# MAGIC # Exploratory Data Analysis — Silver Transactions
# MAGIC
# MAGIC Quick health check on the silver layer: row counts, null rates, currency
# MAGIC mix, and high-risk concentration. Run after each Bronze→Silver job.

# COMMAND ----------
from pyspark.sql import functions as F

silver = spark.read.format("delta").load(
    "abfss://gold@frdp.dfs.core.windows.net/silver/transactions"
)

print(f"Total rows: {silver.count():,}")
silver.printSchema()

# COMMAND ----------
# MAGIC %md ## Null rates per column
nulls = silver.select(
    [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in silver.columns]
)
display(nulls)

# COMMAND ----------
# MAGIC %md ## Currency mix
display(silver.groupBy("currency").count().orderBy(F.col("count").desc()))

# COMMAND ----------
# MAGIC %md ## High-risk concentration over time
display(
    silver.filter(F.col("risk_score") >= 0.8)
    .groupBy(F.to_date("transaction_ts").alias("d"))
    .count()
    .orderBy("d")
)
