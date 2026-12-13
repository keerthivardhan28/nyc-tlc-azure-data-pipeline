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
# MAGIC Dimensions are upserted with Delta `MERGE` so they can grow with each
# MAGIC month. The fact and the aggregate are written with dynamic partition
# MAGIC overwrite, so re-running a month replaces that month's days and nothing
# MAGIC else.
# MAGIC
# MAGIC Code meanings (vendor, payment type) come from the TLC data dictionary:
# MAGIC https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

text_widget("run_date", "", "Run date, YYYY-MM-DD (default: today)")
text_widget("source_month", "", "Source month, YYYY-MM (default: previous month of run_date)")
text_widget("storage_root", "", "Lake root: abfss://... or /Volumes/... or /tmp/tlc")
text_widget("zone_lookup_path", "", "Optional: taxi_zone_lookup.csv path (default: <storage_root>/landing/taxi_zone_lookup.csv)")

# COMMAND ----------

from pyspark.sql import functions as F

RUN_DATE = widget("run_date") or date.today().isoformat()
STORAGE_ROOT = require("storage_root")
MONTH = parse_month(widget("source_month") or month_for_run_date(RUN_DATE))
RUN = run_id()

P = paths(STORAGE_ROOT)
SILVER = f"{P['silver']}/yellow_trips"
GOLD = P["gold"]
ZONE_LOOKUP = (widget("zone_lookup_path") or f"{P['landing']}/taxi_zone_lookup.csv")

print(f"month {MONTH}, gold target {GOLD}")

# COMMAND ----------

silver = spark.read.format("delta").load(SILVER).filter(F.col("pickup_month") == MONTH)  # noqa: F821
rows_in = silver.count()
print(f"silver rows for {MONTH}: {rows_in:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_date
# MAGIC
# MAGIC Generated for the whole span of dates present in this month's silver data,
# MAGIC plus a `-1` member so a fact row with an unparseable date can still point
# MAGIC somewhere instead of breaking the join.

# COMMAND ----------

bounds = silver.select(F.min("pickup_date").alias("min_date"), F.max("pickup_date").alias("max_date")).first()

if bounds.min_date is None:
    raise ValueError(f"No silver rows for {MONTH}. Run 02_silver_transform first.")

dates = spark.sql(  # noqa: F821
    f"SELECT explode(sequence(DATE'{bounds.min_date}', DATE'{bounds.max_date}', INTERVAL 1 DAY)) AS date"
)

dim_date = dates.select(
    F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
    F.col("date").alias("calendar_date"),
    F.year("date").alias("year"),
    F.quarter("date").alias("quarter"),
    F.month("date").alias("month"),
    F.date_format("date", "MMMM").alias("month_name"),
    F.dayofmonth("date").alias("day_of_month"),
    (((F.dayofweek("date") + 5) % 7) + 1).alias("day_of_week_num"),
    F.date_format("date", "EEEE").alias("day_name"),
    ((((F.dayofweek("date") + 5) % 7) + 1) >= 6).alias("is_weekend"),
)

unknown_date = spark.createDataFrame(  # noqa: F821
    [(-1, None, None, None, None, "Unknown", None, None, "Unknown", None)],
    "date_key int, calendar_date date, year int, quarter int, month int, month_name string, "
    "day_of_month int, day_of_week_num int, day_name string, is_weekend boolean",
)

upsert(spark, dim_date.unionByName(unknown_date), f"{GOLD}/dim_date", "date_key")  # noqa: F821
print(f"dim_date rows: {spark.read.format('delta').load(f'{GOLD}/dim_date').count():,}")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_zone
# MAGIC
# MAGIC The zone lookup is the small CSV that ships next to the trip files
# MAGIC (`taxi_zone_lookup.csv`). A trip can carry a null zone id, so `-1` is the
# MAGIC unknown member here too.

# COMMAND ----------

zones = (
    spark.read.option("header", True).option("inferSchema", True).csv(ZONE_LOOKUP)  # noqa: F821
    .select(
        F.col("LocationID").cast("int").alias("zone_key"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        F.col("service_zone").alias("service_zone"),
    )
)

unknown_zone = spark.createDataFrame([(-1, "Unknown", "Unknown", "Unknown")], "zone_key int, borough string, zone string, service_zone string")  # noqa: F821

upsert(spark, zones.unionByName(unknown_zone), f"{GOLD}/dim_zone", "zone_key")  # noqa: F821
print(f"dim_zone rows: {spark.read.format('delta').load(f'{GOLD}/dim_zone').count():,}")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_vendor and dim_payment_type
# MAGIC
# MAGIC Both are built from the codes actually present in this month's data, with
# MAGIC the names from the TLC data dictionary. A code that is not in the dictionary
# MAGIC still gets a row, labelled as unknown, so nothing is silently dropped from
# MAGIC the fact table.

# COMMAND ----------

VENDOR_NAMES = {
    1: "Creative Mobile Technologies, LLC",
    2: "Curb Mobility, LLC",
    6: "Myle Technologies Inc",
    7: "Helix",
}
PAYMENT_NAMES = {
    0: "Flex Fare trip",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}

vendor_codes = sorted({row[0] for row in silver.select("vendor_id").distinct().collect() if row[0] is not None})
vendor_rows = [(code, VENDOR_NAMES.get(code, f"Unknown vendor (id {code})")) for code in vendor_codes] + [(-1, "Unknown")]
dim_vendor = spark.createDataFrame(vendor_rows, "vendor_key int, vendor_name string")  # noqa: F821
upsert(spark, dim_vendor, f"{GOLD}/dim_vendor", "vendor_key")  # noqa: F821

payment_codes = sorted({row[0] for row in silver.select("payment_type_id").distinct().collect() if row[0] is not None})
payment_rows = [(code, PAYMENT_NAMES.get(code, f"Unknown payment type (id {code})")) for code in payment_codes] + [(-1, "Unknown")]
dim_payment = spark.createDataFrame(payment_rows, "payment_type_key int, payment_type_name string")  # noqa: F821
upsert(spark, dim_payment, f"{GOLD}/dim_payment_type", "payment_type_key")  # noqa: F821

print(f"dim_vendor rows: {len(vendor_rows)}, dim_payment_type rows: {len(payment_rows)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_trips
# MAGIC
# MAGIC Keys only, plus the measures. No descriptive text in the fact table, which
# MAGIC is the whole point of the star: rename a zone once in `dim_zone` and every
# MAGIC report follows.

# COMMAND ----------

fact = (
    silver.select(
        F.date_format("pickup_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.coalesce(F.col("pickup_zone_id"), F.lit(-1)).alias("pickup_zone_key"),
        F.coalesce(F.col("dropoff_zone_id"), F.lit(-1)).alias("dropoff_zone_key"),
        F.coalesce(F.col("vendor_id"), F.lit(-1)).alias("vendor_key"),
        F.coalesce(F.col("payment_type_id"), F.lit(-1)).alias("payment_type_key"),
        F.col("pickup_ts"),
        F.col("dropoff_ts"),
        F.col("pickup_date"),
        F.col("pickup_hour"),
        F.col("day_of_week_num"),
        F.col("is_weekend"),
        F.col("passenger_count"),
        F.col("trip_distance_mi"),
        F.col("trip_duration_min"),
        F.col("avg_speed_mph"),
        F.col("fare_amount"),
        F.col("extra_amount"),
        F.col("mta_tax"),
        F.col("tip_amount"),
        F.col("tolls_amount"),
        F.col("improvement_surcharge"),
        F.col("congestion_surcharge"),
        F.col("airport_fee"),
        F.col("cbd_congestion_fee"),
        F.col("total_amount"),
        F.col("tip_pct"),
        F.col("fare_per_mile"),
        F.col("source_month"),
    )
    .withColumn("_gold_run_id", F.lit(RUN))
    .withColumn("_gold_updated_at", F.current_timestamp())
)

spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")  # noqa: F821

(
    fact.write.format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .partitionBy("pickup_date")
    .save(f"{GOLD}/fact_trips")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## daily_zone_revenue
# MAGIC
# MAGIC One small aggregate that answers the first question anyone asks of taxi
# MAGIC data: which zones earn, and when. It is rebuilt from the fact table rather
# MAGIC than from silver, so it can never disagree with the fact.

# COMMAND ----------

fact_month = spark.read.format("delta").load(f"{GOLD}/fact_trips").filter(F.col("source_month") == MONTH)  # noqa: F821

daily_zone = fact_month.groupBy("pickup_date", "pickup_zone_key").agg(
    F.count("*").alias("trips"),
    F.round(F.sum("total_amount"), 2).alias("total_revenue"),
    F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
    F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
    F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
    F.round(F.avg("tip_pct"), 4).alias("avg_tip_pct"),
    F.countDistinct("dropoff_zone_key").alias("distinct_dropoff_zones"),
)

(
    daily_zone.write.format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .partitionBy("pickup_date")
    .save(f"{GOLD}/daily_zone_revenue")
)

# COMMAND ----------

rows_out = fact_month.count()
print(f"fact_trips rows for {MONTH}: {rows_out:,}")

register_table(spark, "gold.fact_trips", f"{GOLD}/fact_trips")  # noqa: F821
register_table(spark, "gold.dim_date", f"{GOLD}/dim_date")  # noqa: F821
register_table(spark, "gold.dim_zone", f"{GOLD}/dim_zone")  # noqa: F821
register_table(spark, "gold.dim_vendor", f"{GOLD}/dim_vendor")  # noqa: F821
register_table(spark, "gold.dim_payment_type", f"{GOLD}/dim_payment_type")  # noqa: F821
register_table(spark, "gold.daily_zone_revenue", f"{GOLD}/daily_zone_revenue")  # noqa: F821
log_run(spark, P["meta"], layer="gold", source_month=MONTH, rows_in=rows_in, rows_out=rows_out, run=RUN)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query it like a BI tool would

# COMMAND ----------

display(  # noqa: F821
    fact_month.alias("f")
    .join(spark.read.format("delta").load(f"{GOLD}/dim_zone").alias("z"), F.col("f.pickup_zone_key") == F.col("z.zone_key"))  # noqa: F821
    .groupBy("z.borough", "z.zone")
    .agg(F.count("*").alias("trips"), F.round(F.sum("total_amount"), 2).alias("revenue"))
    .orderBy(F.desc("revenue"))
    .limit(10)
)
