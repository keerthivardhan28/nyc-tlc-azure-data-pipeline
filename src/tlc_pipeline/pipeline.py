"""The three layers, as functions.

Each ``run_*`` function is what a notebook calls: it validates its input, does
the work, verifies what it wrote, records one run-log row and returns the
numbers. Failures are logged before they are re-raised, so the run log shows a
FAILED row with the error message rather than nothing at all.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import DataFrame, functions as F

from tlc_pipeline.config import PipelineConfig
from tlc_pipeline.delta_io import path_exists, read_delta, register_table, upsert, write_month_replace
from tlc_pipeline.errors import EmptyInputError, MissingSourceError, PipelineError
from tlc_pipeline.observability import (
    STATUS_FAILED,
    STATUS_SUCCEEDED,
    RunLogRecord,
    Timer,
    log_event,
    utcnow,
    write_run_log,
)
from tlc_pipeline.quality import QualityResult, apply_rules, counts_frame
from tlc_pipeline.schema import REQUIRED_BRONZE_COLUMNS, prepare_silver, validate_columns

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


@dataclass
class LayerResult:
    layer: str
    rows_in: int
    rows_out: int
    rows_rejected: int
    duration_seconds: float
    details: dict = field(default_factory=dict)


def _file_name(path: str) -> str:
    return str(path).rstrip("/").split("/")[-1]


def _run_layer(spark, cfg: PipelineConfig, layer: str, work) -> LayerResult:
    """Run one layer's work with timing, structured logs and a run-log row."""
    timer = Timer()
    log_event(
        "layer_started",
        layer=layer,
        source_month=cfg.source_month,
        batch_id=cfg.batch_id,
        run_id=cfg.run,
        storage_root=cfg.storage_root,
    )
    try:
        with timer:
            result = work()
    except Exception as error:
        message = f"{type(error).__name__}: {error}"
        log_event(
            "layer_failed",
            level="error",
            layer=layer,
            source_month=cfg.source_month,
            batch_id=cfg.batch_id,
            run_id=cfg.run,
            duration_seconds=timer.duration_seconds,
            error=message,
        )
        try:
            write_run_log(
                spark,
                cfg.run_log_table,
                RunLogRecord(
                    layer=layer,
                    status=STATUS_FAILED,
                    source_month=cfg.source_month,
                    batch_id=cfg.batch_id,
                    run_id=cfg.run,
                    duration_seconds=timer.duration_seconds,
                    started_at=timer.started_at,
                    finished_at=utcnow(),
                    error=message,
                ),
            )
        except Exception as log_error:  # noqa: BLE001 - never mask the real failure
            print(f"note: could not write the run log for the failed {layer} run ({log_error})")
        if isinstance(error, PipelineError):
            raise
        raise PipelineError(f"{layer} failed for {cfg.source_month}: {error}") from error

    result.duration_seconds = timer.duration_seconds
    log_event(
        "layer_succeeded",
        layer=layer,
        source_month=cfg.source_month,
        batch_id=cfg.batch_id,
        run_id=cfg.run,
        rows_in=result.rows_in,
        rows_out=result.rows_out,
        rows_rejected=result.rows_rejected,
        duration_seconds=timer.duration_seconds,
        **{key: value for key, value in result.details.items() if key not in ("null_metrics", "rules")},
    )
    write_run_log(
        spark,
        cfg.run_log_table,
        RunLogRecord(
            layer=layer,
            status=STATUS_SUCCEEDED,
            source_month=cfg.source_month,
            batch_id=cfg.batch_id,
            run_id=cfg.run,
            rows_in=result.rows_in,
            rows_out=result.rows_out,
            rows_rejected=result.rows_rejected,
            duration_seconds=timer.duration_seconds,
            started_at=timer.started_at,
            finished_at=utcnow(),
            notes=result.details.get("notes", ""),
        ),
    )
    return result


# --------------------------------------------------------------------------
# 01 bronze
# --------------------------------------------------------------------------
def run_bronze(spark, cfg: PipelineConfig) -> LayerResult:
    """Land one monthly parquet file as a Delta table, unchanged, with audit columns."""

    def work() -> LayerResult:
        if not path_exists(spark, cfg.source_file):
            raise MissingSourceError(
                f"source file not found: {cfg.source_file}. "
                f"Download it with `python scripts/download_tlc_data.py --month {cfg.source_month}` "
                "or generate a sample month with "
                f"`python scripts/generate_sample_data.py --month {cfg.source_month}`."
            )
        try:
            raw = spark.read.option("mergeSchema", "true").parquet(cfg.source_file)
        except Exception as error:  # noqa: BLE001 - re-raised with the path attached
            raise PipelineError(f"could not read {cfg.source_file} as parquet: {error}") from error

        validate_columns(raw, REQUIRED_BRONZE_COLUMNS, f"bronze/read {_file_name(cfg.source_file)}")

        bronze = (
            raw.withColumn("source_month", F.lit(cfg.source_month))
            .withColumn("_source_file", F.lit(_file_name(cfg.source_file)))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_run_id", F.lit(cfg.run))
        )
        write_month_replace(spark, bronze, cfg.bronze_table, cfg.source_month, partition_by="source_month")

        rows_out = (
            read_delta(spark, cfg.bronze_table, hint="the bronze write did not produce a table")
            .filter(F.col("source_month") == cfg.source_month)
            .count()
        )
        if rows_out == 0:
            raise PipelineError(
                f"bronze wrote 0 rows for {cfg.source_month} from {cfg.source_file}. "
                "The file parsed but produced no records; check the file, not the pipeline."
            )
        register_table(spark, "bronze.yellow_trips_raw", cfg.bronze_table)
        return LayerResult(
            layer="bronze",
            rows_in=rows_out,
            rows_out=rows_out,
            rows_rejected=0,
            duration_seconds=0.0,
            details={
                "source_file": _file_name(cfg.source_file),
                "columns": len(bronze.columns),
                "notes": f"{_file_name(cfg.source_file)}; {len(raw.columns)} source columns",
            },
        )

    return _run_layer(spark, cfg, "bronze", work)


# --------------------------------------------------------------------------
# 02 silver
# --------------------------------------------------------------------------
def run_silver(spark, cfg: PipelineConfig) -> LayerResult:
    """Clean, conform, derive, validate and deduplicate one month into silver."""

    def work() -> LayerResult:
        bronze = read_delta(
            spark,
            cfg.bronze_table,
            hint="Run notebooks/01_bronze_ingest.py for this month first.",
        )
        bronze_month = bronze.filter(F.col("source_month") == cfg.source_month)
        rows_in = bronze_month.count()
        if rows_in == 0:
            raise EmptyInputError(
                f"bronze has no rows for {cfg.source_month} (table {cfg.bronze_table}). "
                "Check that 01_bronze_ingest ran for this month."
            )

        prepared = prepare_silver(bronze_month)
        result: QualityResult = apply_rules(prepared, cfg.source_month)

        write_month_replace(
            spark,
            result.rejected,
            cfg.rejected_table,
            cfg.source_month,
            partition_by="source_month",
        )
        write_month_replace(
            spark,
            result.valid,
            cfg.silver_table,
            cfg.source_month,
            column="pickup_month",
            partition_by="pickup_date",
        )
        write_month_replace(
            spark,
            counts_frame(spark, result, cfg.source_month, cfg.run),
            cfg.dq_counts_table,
            cfg.source_month,
            partition_by="source_month",
        )

        written = read_delta(spark, cfg.silver_table).filter(F.col("pickup_month") == cfg.source_month).count()
        if written != result.rows_out:
            raise PipelineError(
                f"silver integrity check failed for {cfg.source_month}: the rules kept {result.rows_out} rows "
                f"but the table holds {written} for that month. A stale partition survived the write."
            )

        register_table(spark, "silver.yellow_trips", cfg.silver_table)
        register_table(spark, "dq.rule_counts", cfg.dq_counts_table)
        register_table(spark, "dq.rejected_trips", cfg.rejected_table)

        return LayerResult(
            layer="silver",
            rows_in=rows_in,
            rows_out=written,
            rows_rejected=result.rows_rejected,
            duration_seconds=0.0,
            details={
                "duplicates_removed": result.duplicates_removed,
                "rules": result.counts_by_rule,
                "null_metrics": result.null_metrics,
                "notes": f"{result.rows_rejected} rows rejected, {result.duplicates_removed} duplicates",
            },
        )

    return _run_layer(spark, cfg, "silver", work)


# --------------------------------------------------------------------------
# 03 gold
# --------------------------------------------------------------------------
def _dim_date(spark, silver: DataFrame) -> DataFrame:
    bounds = silver.select(F.min("pickup_date").alias("min_date"), F.max("pickup_date").alias("max_date")).first()
    if bounds is None or bounds.min_date is None:
        raise EmptyInputError("silver has no pickup dates for this month, so dim_date cannot be built")

    dates = spark.sql(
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
    unknown = spark.createDataFrame(
        [(-1, None, None, None, None, "Unknown", None, None, "Unknown", None)],
        "date_key int, calendar_date date, year int, quarter int, month int, month_name string, "
        "day_of_month int, day_of_week_num int, day_name string, is_weekend boolean",
    )
    return dim_date.unionByName(unknown)


def _dim_zone(spark, zone_lookup_path: str) -> DataFrame:
    if not path_exists(spark, zone_lookup_path):
        raise MissingSourceError(
            f"zone lookup not found: {zone_lookup_path}. "
            "Download it with `python scripts/download_tlc_data.py --zone-lookup-only`, "
            "or pass zone_lookup_path."
        )
    zones = spark.read.option("header", True).option("inferSchema", True).csv(zone_lookup_path).select(
        F.col("LocationID").cast("int").alias("zone_key"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        F.col("service_zone").alias("service_zone"),
    )
    unknown = spark.createDataFrame(
        [(-1, "Unknown", "Unknown", "Unknown")], "zone_key int, borough string, zone string, service_zone string"
    )
    return zones.unionByName(unknown)


def run_gold(spark, cfg: PipelineConfig) -> LayerResult:
    """Build the star schema and the daily zone aggregate for one month."""

    def work() -> LayerResult:
        silver = read_delta(
            spark,
            cfg.silver_table,
            hint="Run notebooks/02_silver_transform.py for this month first.",
        ).filter(F.col("pickup_month") == cfg.source_month)
        rows_in = silver.count()
        if rows_in == 0:
            raise EmptyInputError(
                f"silver has no rows for {cfg.source_month} (table {cfg.silver_table}); nothing to model."
            )

        gold = cfg.gold_root
        upsert(spark, _dim_date(spark, silver), f"{gold}/dim_date", "date_key")
        upsert(spark, _dim_zone(spark, cfg.zone_lookup), f"{gold}/dim_zone", "zone_key")

        vendor_codes = sorted({row[0] for row in silver.select("vendor_id").distinct().collect() if row[0] is not None})
        vendor_rows = [(code, VENDOR_NAMES.get(code, f"Unknown vendor (id {code})")) for code in vendor_codes] + [
            (-1, "Unknown")
        ]
        upsert(
            spark,
            spark.createDataFrame(vendor_rows, "vendor_key int, vendor_name string"),
            f"{gold}/dim_vendor",
            "vendor_key",
        )

        payment_codes = sorted(
            {row[0] for row in silver.select("payment_type_id").distinct().collect() if row[0] is not None}
        )
        payment_rows = [(code, PAYMENT_NAMES.get(code, f"Unknown payment type (id {code})")) for code in payment_codes] + [
            (-1, "Unknown")
        ]
        upsert(
            spark,
            spark.createDataFrame(payment_rows, "payment_type_key int, payment_type_name string"),
            f"{gold}/dim_payment_type",
            "payment_type_key",
        )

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
            .withColumn("_gold_run_id", F.lit(cfg.run))
            .withColumn("_gold_updated_at", F.current_timestamp())
        )

        write_month_replace(spark, fact, f"{gold}/fact_trips", cfg.source_month, partition_by="pickup_date")

        daily_zone = fact.groupBy("source_month", "pickup_date", "pickup_zone_key").agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("tip_pct"), 4).alias("avg_tip_pct"),
            F.countDistinct("dropoff_zone_key").alias("distinct_dropoff_zones"),
        )
        write_month_replace(
            spark,
            daily_zone,
            f"{gold}/daily_zone_revenue",
            cfg.source_month,
            partition_by="pickup_date",
        )

        rows_out = read_delta(spark, f"{gold}/fact_trips").filter(F.col("source_month") == cfg.source_month).count()
        if rows_out != rows_in:
            raise PipelineError(
                f"gold integrity check failed for {cfg.source_month}: silver had {rows_in} rows "
                f"but fact_trips holds {rows_out} for that month."
            )

        for table in ("fact_trips", "dim_date", "dim_zone", "dim_vendor", "dim_payment_type", "daily_zone_revenue"):
            register_table(spark, f"gold.{table}", f"{gold}/{table}")

        return LayerResult(
            layer="gold",
            rows_in=rows_in,
            rows_out=rows_out,
            rows_rejected=0,
            duration_seconds=0.0,
            details={
                "dim_vendor_rows": len(vendor_rows),
                "dim_payment_type_rows": len(payment_rows),
                "notes": "star schema and daily zone aggregate rebuilt for the month",
            },
        )

    return _run_layer(spark, cfg, "gold", work)
