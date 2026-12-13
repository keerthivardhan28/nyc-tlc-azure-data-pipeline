# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: clean, conform, and derive trip measures
# MAGIC
# MAGIC Silver turns the raw bronze rows into one clean trip record per row:
# MAGIC
# MAGIC * typed columns with stable names (`pickup_zone_id`, not `PULocationID`)
# MAGIC * data quality rules applied one at a time, each one counted
# MAGIC * derived measures (duration, speed, tip share) computed once, here
# MAGIC * duplicates removed on a natural key
# MAGIC
# MAGIC The rule counts are written to a Delta table so a rising rejection rate is
# MAGIC visible instead of silent.
# MAGIC
# MAGIC **Idempotency:** the write runs with `partitionOverwriteMode=dynamic`, so
# MAGIC re-running this month replaces exactly the `pickup_date` partitions it
# MAGIC produces and leaves every other day untouched.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

text_widget("run_date", "", "Run date, YYYY-MM-DD (default: today)")
text_widget("source_month", "", "Source month, YYYY-MM (default: previous month of run_date)")
text_widget("storage_root", "", "Lake root: abfss://... or /Volumes/... or /tmp/tlc")

# COMMAND ----------

from pyspark.sql import functions as F

RUN_DATE = widget("run_date") or date.today().isoformat()
STORAGE_ROOT = require("storage_root")
MONTH = parse_month(widget("source_month") or month_for_run_date(RUN_DATE))
RUN = run_id()

P = paths(STORAGE_ROOT)
BRONZE = f"{P['bronze']}/yellow_trips_raw"
SILVER = f"{P['silver']}/yellow_trips"
DQ = f"{P['dq']}/rule_counts"

start, end = month_bounds(MONTH)
print(f"month {MONTH}: {start} .. {end}")

# COMMAND ----------

bronze = spark.read.format("delta").load(BRONZE).filter(F.col("source_month") == MONTH)  # noqa: F821
rows_in = bronze.count()
print(f"bronze rows for {MONTH}: {rows_in:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rename and type
# MAGIC
# MAGIC Optional columns are read defensively: `congestion_surcharge`,
# MAGIC `airport_fee` and `cbd_congestion_fee` do not exist in every year of TLC
# MAGIC data, and a hard `F.col()` on a missing column fails the whole job.

# COMMAND ----------


def optional(column: str, dtype: str = "double"):
    """A typed column if it exists in this month's file, otherwise typed NULL."""
    return F.col(column).cast(dtype) if column in bronze.columns else F.lit(None).cast(dtype)


typed = bronze.select(
    F.col("VendorID").cast("int").alias("vendor_id"),
    F.col("tpep_pickup_datetime").cast("timestamp").alias("pickup_ts"),
    F.col("tpep_dropoff_datetime").cast("timestamp").alias("dropoff_ts"),
    F.col("passenger_count").cast("int").alias("passenger_count"),
    F.col("trip_distance").cast("double").alias("trip_distance_mi"),
    F.col("RatecodeID").cast("int").alias("rate_code_id"),
    F.col("store_and_fwd_flag").alias("store_and_fwd_flag"),
    F.col("PULocationID").cast("int").alias("pickup_zone_id"),
    F.col("DOLocationID").cast("int").alias("dropoff_zone_id"),
    F.col("payment_type").cast("int").alias("payment_type_id"),
    F.col("fare_amount").cast("double").alias("fare_amount"),
    F.col("extra").cast("double").alias("extra_amount"),
    F.col("mta_tax").cast("double").alias("mta_tax"),
    F.col("tip_amount").cast("double").alias("tip_amount"),
    F.col("tolls_amount").cast("double").alias("tolls_amount"),
    F.col("improvement_surcharge").cast("double").alias("improvement_surcharge"),
    F.col("total_amount").cast("double").alias("total_amount"),
    optional("congestion_surcharge").alias("congestion_surcharge"),
    optional("airport_fee").alias("airport_fee"),
    optional("cbd_congestion_fee").alias("cbd_congestion_fee"),
    F.col("source_month"),
    F.col("_source_file"),
    F.col("_ingested_at"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Derive measures
# MAGIC
# MAGIC `day_of_week_num` follows the ISO convention (Monday = 1, Sunday = 7).
# MAGIC Spark's own `dayofweek()` starts on Sunday, which is a classic off-by-one
# MAGIC source in weekly reporting.

# COMMAND ----------

duration_min = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0

derived = (
    typed.withColumn("trip_duration_min", F.round(duration_min, 2))
    .withColumn("pickup_date", F.to_date("pickup_ts"))
    .withColumn("pickup_month", F.date_format("pickup_ts", "yyyy-MM"))
    .withColumn("pickup_hour", F.hour("pickup_ts"))
    .withColumn("day_of_week_num", ((F.dayofweek("pickup_ts") + 5) % 7) + 1)
    .withColumn("is_weekend", (((F.dayofweek("pickup_ts") + 5) % 7) + 1) >= 6)
    .withColumn(
        "avg_speed_mph",
        F.when(F.col("trip_duration_min") > 0, F.round(F.col("trip_distance_mi") / (F.col("trip_duration_min") / 60.0), 2)),
    )
    .withColumn(
        "tip_pct",
        F.when(F.col("fare_amount") > 0, F.round(F.col("tip_amount") / F.col("fare_amount"), 4)),
    )
    .withColumn(
        "fare_per_mile",
        F.when(F.col("trip_distance_mi") > 0, F.round(F.col("fare_amount") / F.col("trip_distance_mi"), 2)),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality rules
# MAGIC
# MAGIC Applied in order. Each rule is counted, so the DQ table shows where rows
# MAGIC went and you can defend every exclusion in an interview.
# MAGIC
# MAGIC The thresholds are deliberately loose: a 200 mile trip inside New York is
# MAGIC impossible, a 3 mile trip is normal. The rules remove records that cannot
# MAGIC be a taxi trip, not records that are merely unusual.

# COMMAND ----------

rules = [
    ("pickup_not_null", "tpep_pickup_datetime IS NOT NULL"),
    ("dropoff_not_null", "tpep_dropoff_datetime IS NOT NULL"),
    ("dropoff_after_pickup", "tpep_dropoff_datetime > tpep_pickup_datetime"),
    ("duration_1_to_360_minutes", "trip_duration_min BETWEEN 1 AND 360"),
    ("distance_over_0_under_200_miles", "trip_distance_mi > 0 AND trip_distance_mi <= 200"),
    ("passengers_0_to_8", "passenger_count IS NULL OR passenger_count BETWEEN 0 AND 8"),
    ("fare_not_negative", "fare_amount >= 0"),
    ("total_not_negative", "total_amount >= 0"),
    ("pickup_zone_present", "pickup_zone_id IS NOT NULL"),
    ("pickup_inside_source_month", f"pickup_date >= DATE'{start}' AND pickup_date < DATE'{end}'"),
]

dq_rows: list[tuple[str, int, int]] = []
current = derived
for rule_name, condition in rules:
    before = current.count()
    current = current.filter(F.expr(condition))
    after = current.count()
    dq_rows.append((rule_name, before, before - after))

clean = current

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deduplicate
# MAGIC
# MAGIC TLC files occasionally repeat a record. There is no official trip id, so the
# MAGIC natural key is the set of columns that describe the trip itself. Two genuine
# MAGIC trips with an identical vendor, timestamps, zones and total are
# MAGIC indistinguishable in this dataset, so the key is a documented approximation.

# COMMAND ----------

NATURAL_KEY = [
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pickup_zone_id",
    "dropoff_zone_id",
    "total_amount",
]

before_dedupe = clean.count()
silver = clean.dropDuplicates(NATURAL_KEY)
duplicates_removed = before_dedupe - silver.count()
dq_rows.append(("duplicate_trip_removed", before_dedupe, duplicates_removed))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write silver
# MAGIC
# MAGIC `partitionOverwriteMode=dynamic` is the important line: it makes the
# MAGIC overwrite apply only to the `pickup_date` partitions present in this batch,
# MAGIC so re-running one month never deletes another month's history.

# COMMAND ----------

spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")  # noqa: F821

(
    silver.write.format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .partitionBy("pickup_date")
    .save(SILVER)
)

rows_out = spark.read.format("delta").load(SILVER).filter(F.col("pickup_month") == MONTH).count()  # noqa: F821
print(f"silver rows for {MONTH}: {rows_out:,} (from {rows_in:,} bronze rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the rule counts and the run log

# COMMAND ----------

dq_schema = "rule string, rows_before long, rows_dropped long, source_month string, run_id string, logged_at timestamp"
dq_frame = spark.createDataFrame(  # noqa: F821
    [(rule, int(before), int(dropped), MONTH, RUN, datetime.utcnow()) for rule, before, dropped in dq_rows],
    dq_schema,
)

(
    dq_frame.write.format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"source_month = '{MONTH}'")
    .partitionBy("source_month")
    .save(DQ)
)

register_table(spark, "silver.yellow_trips", SILVER)  # noqa: F821
register_table(spark, "dq.rule_counts", DQ)  # noqa: F821
log_run(spark, P["meta"], layer="silver", source_month=MONTH, rows_in=rows_in, rows_out=rows_out, run=RUN, notes=f"{duplicates_removed} duplicate rows removed")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Look at the result

# COMMAND ----------

display(dq_frame.orderBy(F.desc("rows_dropped")))  # noqa: F821

# COMMAND ----------

display(  # noqa: F821
    spark.read.format("delta").load(SILVER)  # noqa: F821
    .filter(F.col("pickup_month") == MONTH)
    .select("pickup_ts", "pickup_zone_id", "dropoff_zone_id", "trip_distance_mi", "trip_duration_min", "avg_speed_mph", "total_amount", "tip_pct")
    .orderBy(F.desc("total_amount"))
    .limit(10)
)
