# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze: land the raw TLC file as a Delta table
# MAGIC
# MAGIC Bronze does one job: take the monthly parquet file that
# MAGIC `scripts/download_tlc_data.py` (or the ADF copy activity) put in the landing
# MAGIC folder and register it as a Delta table, unchanged, with audit columns.
# MAGIC
# MAGIC No cleansing happens here. If a number is wrong in silver, you can always
# MAGIC come back to exactly what the source said.
# MAGIC
# MAGIC **Idempotency:** the write uses `replaceWhere source_month = 'YYYY-MM'`, so
# MAGIC re-running this notebook for the same month replaces that month's rows
# MAGIC instead of appending a second copy, and a re-published file replaces the
# MAGIC old rows completely.
# MAGIC
# MAGIC **Validation before the write:** the file must contain the columns every
# MAGIC TLC yellow-taxi month has had (`VendorID`, `tpep_pickup_datetime`, ...). A
# MAGIC file that does not is not a TLC month, and the notebook stops with the
# MAGIC missing column names instead of writing a broken bronze table.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

from pyspark.sql import functions as F

cfg = pipeline_config()
print(f"source_month  : {cfg.source_month}")
print(f"source file   : {cfg.source_file}")
print(f"bronze target : {cfg.bronze_table}")

result = run_bronze(spark, cfg)  # noqa: F821

print(f"\nbronze rows for {cfg.source_month}: {result.rows_out:,} ({result.duration_seconds:.1f}s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sanity check
# MAGIC
# MAGIC A quick look at the month boundaries. If the file contains records outside
# MAGIC the month it is named for (real TLC files do), the silver layer rejects
# MAGIC them with the reason `pickup_inside_source_month` and counts them.

# COMMAND ----------

display(  # noqa: F821
    spark.read.format("delta").load(cfg.bronze_table)  # noqa: F821
    .filter(F.col("source_month") == cfg.source_month)
    .select(
        F.min("tpep_pickup_datetime").alias("min_pickup"),
        F.max("tpep_pickup_datetime").alias("max_pickup"),
        F.count("*").alias("rows"),
    )
)
