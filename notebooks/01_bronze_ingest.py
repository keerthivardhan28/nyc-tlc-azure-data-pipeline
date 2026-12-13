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
# MAGIC **Idempotency:** the write uses `replaceWhere` on the `source_month`
# MAGIC partition, so re-running this notebook for the same month replaces that
# MAGIC month's rows instead of appending a second copy.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

text_widget("run_date", "", "Run date, YYYY-MM-DD (default: today)")
text_widget("source_month", "", "Source month, YYYY-MM (default: previous month of run_date)")
text_widget("storage_root", "", "Lake root: abfss://... or /Volumes/... or /tmp/tlc")
text_widget("landing_path", "", "Optional: folder holding the raw parquet files (default: <storage_root>/landing)")

# COMMAND ----------

import os

from pyspark.sql import functions as F

RUN_DATE = widget("run_date") or date.today().isoformat()
STORAGE_ROOT = require("storage_root")
MONTH = parse_month(widget("source_month") or month_for_run_date(RUN_DATE))
RUN = run_id()

P = paths(STORAGE_ROOT)
LANDING = (widget("landing_path") or P["landing"]).rstrip("/")
SOURCE_FILE = f"{LANDING}/yellow_tripdata_{MONTH}.parquet"

print(f"run_date      : {RUN_DATE}")
print(f"source_month  : {MONTH}")
print(f"source file   : {SOURCE_FILE}")
print(f"bronze target : {P['bronze']}/yellow_trips_raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the raw file
# MAGIC
# MAGIC The TLC schema drifts between years (for example `airport_fee` appears in
# MAGIC 2021 and `cbd_congestion_fee` in 2025), so bronze is read with
# MAGIC `mergeSchema` enabled and written with it enabled too.

# COMMAND ----------

raw = spark.read.option("mergeSchema", "true").parquet(SOURCE_FILE)  # noqa: F821
rows_in = raw.count()
print(f"read {rows_in:,} rows, {len(raw.columns)} columns")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add audit columns and write
# MAGIC
# MAGIC Audit columns answer "where did this row come from and when did we load it"
# MAGIC without touching the source columns.

# COMMAND ----------

bronze = (
    raw.withColumn("source_month", F.lit(MONTH))
    .withColumn("_source_file", F.lit(os.path.basename(SOURCE_FILE)))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_run_id", F.lit(RUN))
)

(
    bronze.write.format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .option("replaceWhere", f"source_month = '{MONTH}'")
    .partitionBy("source_month")
    .save(f"{P['bronze']}/yellow_trips_raw")
)

rows_out = spark.read.format("delta").load(f"{P['bronze']}/yellow_trips_raw").filter(F.col("source_month") == MONTH).count()  # noqa: F821
print(f"bronze rows for {MONTH}: {rows_out:,}")

# COMMAND ----------

register_table(spark, "bronze.yellow_trips_raw", f"{P['bronze']}/yellow_trips_raw")  # noqa: F821
log_run(spark, P["meta"], layer="bronze", source_month=MONTH, rows_in=rows_in, rows_out=rows_out, run=RUN, notes=os.path.basename(SOURCE_FILE))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sanity check
# MAGIC
# MAGIC A quick look at the month boundaries. If the file contains records outside
# MAGIC the month it is named for (real TLC files do), the silver layer drops them
# MAGIC and counts how many it dropped.

# COMMAND ----------

(
    spark.read.format("delta").load(f"{P['bronze']}/yellow_trips_raw")  # noqa: F821
    .filter(F.col("source_month") == MONTH)
    .select(
        F.min("tpep_pickup_datetime").alias("min_pickup"),
        F.max("tpep_pickup_datetime").alias("max_pickup"),
        F.count("*").alias("rows"),
    )
    .show(truncate=False)
)
