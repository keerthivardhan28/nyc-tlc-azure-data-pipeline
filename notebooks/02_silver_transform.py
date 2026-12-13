# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: clean, conform, validate, deduplicate
# MAGIC
# MAGIC Silver turns the raw bronze rows into one clean trip record per row:
# MAGIC
# MAGIC * typed columns with stable names (`pickup_zone_id`, not `PULocationID`)
# MAGIC * data quality rules applied in one pass, each row rejected for exactly one
# MAGIC   reason, the first rule it fails
# MAGIC * derived measures (duration, speed, tip share) computed once, here
# MAGIC * duplicates removed on a documented natural key
# MAGIC
# MAGIC Three Delta tables come out of this notebook:
# MAGIC
# MAGIC | Table | What it holds |
# MAGIC | --- | --- |
# MAGIC | `silver.yellow_trips` | rows that passed every rule, deduplicated |
# MAGIC | `dq.rejected_trips` | the rejected rows themselves, with `_reject_rule` and `_reject_reason` |
# MAGIC | `dq.rule_counts` | rows in and rows dropped per rule, per month |
# MAGIC
# MAGIC Keeping the rejected rows (not just their count) is what makes a rule
# MAGIC change reviewable: you can look at the 250 rows a rule removed instead of
# MAGIC trusting the number.
# MAGIC
# MAGIC **Idempotency:** every write replaces the whole month
# MAGIC (`replaceWhere` on `pickup_month` / `source_month`), so re-running a month
# MAGIC cannot leave a stale day partition behind, and cannot touch another month.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

from pyspark.sql import functions as F

cfg = pipeline_config()
print(f"month {cfg.source_month}, rules: {', '.join(rule.name for rule in rules_for_month(cfg.source_month))}")

result = run_silver(spark, cfg)  # noqa: F821

print(
    f"\nsilver rows for {cfg.source_month}: {result.rows_out:,} "
    f"(from {result.rows_in:,} bronze rows, {result.rows_rejected:,} rejected, "
    f"{result.details['duplicates_removed']:,} duplicates, {result.duration_seconds:.1f}s)"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## What each rule removed

# COMMAND ----------

display(  # noqa: F821
    spark.read.format("delta").load(cfg.dq_counts_table)  # noqa: F821
    .filter(F.col("source_month") == cfg.source_month)
    .orderBy(F.desc("rows_dropped"), "rule")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The rejected rows themselves
# MAGIC
# MAGIC `_reject_rule` is the rule name (the same one in `dq.rule_counts`),
# MAGIC `_reject_reason` is the human sentence. Nothing is dropped silently: every
# MAGIC bronze row for the month is either in silver or in this table.

# COMMAND ----------

display(  # noqa: F821
    spark.read.format("delta").load(cfg.rejected_table)  # noqa: F821
    .filter(F.col("source_month") == cfg.source_month)
    .groupBy("_reject_rule", "_reject_reason")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

display(  # noqa: F821
    spark.read.format("delta").load(cfg.silver_table)  # noqa: F821
    .filter(F.col("pickup_month") == cfg.source_month)
    .select("pickup_ts", "pickup_zone_id", "dropoff_zone_id", "trip_distance_mi", "trip_duration_min", "avg_speed_mph", "total_amount", "tip_pct")
    .orderBy(F.desc("total_amount"))
    .limit(10)
)
