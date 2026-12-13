"""Column contracts, type casting and derived measures for the silver layer.

The column names are defined once here. Bronze keeps TLC's original names
(``PULocationID``, ``tpep_pickup_datetime``, ...) and everything downstream uses
the snake_case names below, so a rule or a test can never reference a column
that the transformation does not produce.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from tlc_pipeline.errors import SchemaValidationError

#: Columns every TLC yellow-taxi file has had for the whole period this repo
#: targets. Missing one of these means the file is not what we think it is.
REQUIRED_BRONZE_COLUMNS: tuple[str, ...] = (
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
)

#: Columns TLC added over the years. A month that predates one of them still
#: has to flow through the same code, so these are cast defensively.
OPTIONAL_BRONZE_COLUMNS: dict[str, str] = {
    "congestion_surcharge": "double",
    "airport_fee": "double",
    "cbd_congestion_fee": "double",
}

#: Audit columns the bronze notebook adds. Silver carries two of them forward.
BRONZE_AUDIT_COLUMNS: tuple[str, ...] = ("source_month", "_source_file", "_ingested_at", "_run_id")

#: Output of :func:`typed_trips`, in order.
TYPED_COLUMNS: tuple[str, ...] = (
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "passenger_count",
    "trip_distance_mi",
    "rate_code_id",
    "store_and_fwd_flag",
    "pickup_zone_id",
    "dropoff_zone_id",
    "payment_type_id",
    "fare_amount",
    "extra_amount",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
    "source_month",
    "_source_file",
    "_ingested_at",
    "_bronze_run_id",
)

#: Extra columns :func:`add_derived_measures` adds.
DERIVED_COLUMNS: tuple[str, ...] = (
    "trip_duration_min",
    "pickup_date",
    "pickup_month",
    "pickup_hour",
    "day_of_week_num",
    "is_weekend",
    "avg_speed_mph",
    "tip_pct",
    "fare_per_mile",
)

#: What silver promises to the gold layer.
SILVER_COLUMNS: tuple[str, ...] = TYPED_COLUMNS + DERIVED_COLUMNS

#: Fields whose nulls are worth counting every month.
CRITICAL_COLUMNS: tuple[str, ...] = (
    "pickup_ts",
    "dropoff_ts",
    "fare_amount",
    "total_amount",
    "trip_distance_mi",
    "passenger_count",
    "pickup_zone_id",
    "dropoff_zone_id",
    "payment_type_id",
    "vendor_id",
)


def validate_columns(df: DataFrame, required, stage: str) -> None:
    """Raise :class:`SchemaValidationError` listing the columns ``df`` lacks."""
    present = set(df.columns)
    missing = [column for column in required if column not in present]
    if missing:
        raise SchemaValidationError(
            f"{stage}: missing column(s) {missing}. "
            f"Columns present ({len(df.columns)}): {sorted(present)}"
        )


def assert_columns(df: DataFrame, expected, stage: str) -> None:
    """Raise if ``df`` does not have exactly the expected columns."""
    actual = list(df.columns)
    if actual != list(expected):
        missing = [column for column in expected if column not in actual]
        unexpected = [column for column in actual if column not in expected]
        raise SchemaValidationError(
            f"{stage}: column set does not match the contract. "
            f"missing={missing} unexpected={unexpected}"
        )


def _cast(column: str, dtype: str) -> Column:
    """Cast a column, returning null instead of failing on a malformed value.

    ``try_cast`` (Spark SQL) keeps a bad string out of the job-failure path and
    into the null metrics, which is what the quality layer is for.
    """
    return F.expr(f"try_cast(`{column}` as {dtype})")


def typed_trips(bronze: DataFrame) -> DataFrame:
    """Bronze (TLC column names) -> typed, renamed silver columns."""
    validate_columns(bronze, REQUIRED_BRONZE_COLUMNS, "typed_trips/bronze")

    def optional(column: str, dtype: str = "double") -> Column:
        if column in bronze.columns:
            return _cast(column, dtype)
        return F.lit(None).cast(dtype)

    typed = bronze.select(
        _cast("VendorID", "int").alias("vendor_id"),
        _cast("tpep_pickup_datetime", "timestamp").alias("pickup_ts"),
        _cast("tpep_dropoff_datetime", "timestamp").alias("dropoff_ts"),
        _cast("passenger_count", "int").alias("passenger_count"),
        _cast("trip_distance", "double").alias("trip_distance_mi"),
        _cast("RatecodeID", "int").alias("rate_code_id"),
        F.col("store_and_fwd_flag").alias("store_and_fwd_flag"),
        _cast("PULocationID", "int").alias("pickup_zone_id"),
        _cast("DOLocationID", "int").alias("dropoff_zone_id"),
        _cast("payment_type", "int").alias("payment_type_id"),
        _cast("fare_amount", "double").alias("fare_amount"),
        _cast("extra", "double").alias("extra_amount"),
        _cast("mta_tax", "double").alias("mta_tax"),
        _cast("tip_amount", "double").alias("tip_amount"),
        _cast("tolls_amount", "double").alias("tolls_amount"),
        _cast("improvement_surcharge", "double").alias("improvement_surcharge"),
        _cast("total_amount", "double").alias("total_amount"),
        optional("congestion_surcharge").alias("congestion_surcharge"),
        optional("airport_fee").alias("airport_fee"),
        optional("cbd_congestion_fee").alias("cbd_congestion_fee"),
        F.col("source_month"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.col("_run_id").alias("_bronze_run_id"),
    )
    assert_columns(typed, TYPED_COLUMNS, "typed_trips/output")
    return typed


def add_derived_measures(typed: DataFrame) -> DataFrame:
    """Add duration, calendar and rate measures to the typed frame.

    ``day_of_week_num`` follows ISO (Monday = 1, Sunday = 7). Spark's
    ``dayofweek()`` starts on Sunday, which is a classic off-by-one source in
    weekly reporting.
    """
    validate_columns(typed, TYPED_COLUMNS, "add_derived_measures/input")

    duration_min = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0
    iso_day_of_week = ((F.dayofweek("pickup_ts") + 5) % 7) + 1

    derived = (
        typed.withColumn("trip_duration_min", F.round(duration_min, 2))
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_month", F.date_format("pickup_ts", "yyyy-MM"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("day_of_week_num", iso_day_of_week)
        .withColumn("is_weekend", iso_day_of_week >= 6)
        .withColumn(
            "avg_speed_mph",
            F.when(
                F.col("trip_duration_min") > 0,
                F.round(F.col("trip_distance_mi") / (F.col("trip_duration_min") / 60.0), 2),
            ),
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
    assert_columns(derived, SILVER_COLUMNS, "add_derived_measures/output")
    return derived


def prepare_silver(bronze: DataFrame) -> DataFrame:
    """Typed columns plus derived measures: everything the rules run against."""
    return add_derived_measures(typed_trips(bronze))
