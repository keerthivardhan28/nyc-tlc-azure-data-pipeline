# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold: star schema for analytics
# MAGIC
# MAGIC Gold is the layer a BI tool or an analyst queries, so it is modelled rather
# MAGIC than just cleaned:
# MAGIC
# MAGIC | table | grain |
# MAGIC | --- | --- |
# MAGIC | `fact_trips` | one row per completed trip |
# MAGIC | `dim_date` | one row per calendar day |
# MAGIC | `dim_zone` | one row per TLC taxi zone (borough / zone / service zone) |
# MAGIC | `dim_vendor` | one row per TPEP vendor code |
# MAGIC | `dim_payment_type` | one row per payment type code |
# MAGIC | `daily_zone_revenue` | one row per pickup date x pickup zone |
# MAGIC
# MAGIC Dimensions are upserted with Delta `MERGE`, so they grow with each month
# MAGIC and a re-run overwrites a member instead of duplicating it. The fact and
# MAGIC the aggregate are written with `replaceWhere` on `source_month`, so
# MAGIC re-running a month replaces that month and nothing else.
# MAGIC
# MAGIC Code meanings (vendor, payment type) come from the TLC data dictionary:
# MAGIC https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

from pyspark.sql import functions as F

cfg = pipeline_config()
print(f"month {cfg.source_month}, gold target {cfg.gold_root}, zone lookup {cfg.zone_lookup}")

result = run_gold(spark, cfg)  # noqa: F821

print(f"\nfact_trips rows for {cfg.source_month}: {result.rows_out:,} ({result.duration_seconds:.1f}s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query it like a BI tool would

# COMMAND ----------

fact = spark.read.format("delta").load(f"{cfg.gold_root}/fact_trips").filter(F.col("source_month") == cfg.source_month)  # noqa: F821
zones = spark.read.format("delta").load(f"{cfg.gold_root}/dim_zone")  # noqa: F821

display(  # noqa: F821
    fact.alias("f")
    .join(zones.alias("z"), F.col("f.pickup_zone_key") == F.col("z.zone_key"))
    .groupBy("z.borough", "z.zone")
    .agg(F.count("*").alias("trips"), F.round(F.sum("total_amount"), 2).alias("revenue"))
    .orderBy(F.desc("revenue"))
    .limit(10)
)
