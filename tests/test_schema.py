"""Column contracts and the typed/derived transformation."""

from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.sql import functions as F

from tlc_pipeline.errors import SchemaValidationError
from tlc_pipeline.schema import (
    DERIVED_COLUMNS,
    REQUIRED_BRONZE_COLUMNS,
    SILVER_COLUMNS,
    TYPED_COLUMNS,
    add_derived_measures,
    assert_columns,
    prepare_silver,
    typed_trips,
    validate_columns,
)
from tests.conftest import clean_row


def test_typed_trips_produces_the_contract(bronze_frame):
    typed = typed_trips(bronze_frame)
    assert_columns(typed, TYPED_COLUMNS, "test")
    assert typed.count() == 6


def test_typed_trips_renames_and_casts(bronze_frame):
    row = typed_trips(bronze_frame).orderBy("pickup_ts").first()
    assert row.pickup_zone_id == 161
    assert row.dropoff_zone_id == 236
    assert row.trip_distance_mi == pytest.approx(2.5)
    assert row.total_amount == pytest.approx(16.5)
    assert row._bronze_run_id == "TESTRUN"


def test_typed_trips_fills_missing_optional_columns_with_typed_nulls(make_bronze):
    """A 2019 file has no airport_fee and a 2025 file has cbd_congestion_fee."""
    frame = make_bronze([clean_row(0)]).drop("airport_fee", "congestion_surcharge")
    row = typed_trips(frame).first()
    assert row.airport_fee is None
    assert row.congestion_surcharge is None
    assert row.cbd_congestion_fee is None


def test_typed_trips_reports_missing_required_columns(make_bronze):
    frame = make_bronze([clean_row(0)]).drop("PULocationID")
    with pytest.raises(SchemaValidationError) as error:
        typed_trips(frame)
    assert "PULocationID" in str(error.value)
    assert "typed_trips/bronze" in str(error.value)


def test_validate_columns_lists_every_missing_column(make_bronze):
    frame = make_bronze([clean_row(0)]).drop("VendorID", "payment_type")
    with pytest.raises(SchemaValidationError) as error:
        validate_columns(frame, REQUIRED_BRONZE_COLUMNS, "unit")
    assert "VendorID" in str(error.value) and "payment_type" in str(error.value)


def test_malformed_numbers_become_null_instead_of_failing(spark):
    """try_cast: a dirty string must not kill the job, it must show up as a null."""
    schema = (
        "VendorID string, tpep_pickup_datetime string, tpep_dropoff_datetime string, passenger_count string, "
        "trip_distance string, RatecodeID string, store_and_fwd_flag string, PULocationID string, "
        "DOLocationID string, payment_type string, fare_amount string, extra string, mta_tax string, "
        "tip_amount string, tolls_amount string, improvement_surcharge string, total_amount string"
    )
    frame = spark.createDataFrame(
        [
            (
                "1",
                "2024-01-01 08:00:00",
                "2024-01-01 08:20:00",
                "1",
                "not-a-number",
                "1",
                "N",
                "161",
                "236",
                "1",
                "12.5",
                "0.5",
                "0.5",
                "2.0",
                "0.0",
                "1.0",
                "16.5",
            )
        ],
        schema,
    )
    frame = (
        frame.withColumn("source_month", F.lit("2024-01"))
        .withColumn("_source_file", F.lit("x.parquet"))
        .withColumn("_ingested_at", F.lit(datetime(2024, 2, 1)).cast("timestamp"))
        .withColumn("_run_id", F.lit("R"))
    )
    row = typed_trips(frame).first()
    assert row.trip_distance_mi is None
    assert row.pickup_zone_id == 161


def test_derived_measures_use_iso_days_and_guarded_rates(bronze_frame):
    derived = add_derived_measures(typed_trips(bronze_frame))
    assert_columns(derived, SILVER_COLUMNS, "test")

    # 2024-01-01 was a Monday: ISO day 1, not a weekend.
    monday = derived.filter(F.col("pickup_ts") == datetime(2024, 1, 1, 8, 0)).first()
    assert monday.day_of_week_num == 1
    assert monday.is_weekend is False
    assert monday.trip_duration_min == pytest.approx(20.0)
    assert monday.avg_speed_mph == pytest.approx(7.5)
    assert monday.pickup_hour == 8
    assert str(monday.pickup_date) == "2024-01-01"
    assert monday.tip_pct == pytest.approx(0.16)
    assert monday.fare_per_mile == pytest.approx(5.0)


def test_derived_rates_are_null_when_the_denominator_is_zero(make_bronze):
    frame = make_bronze([clean_row(0, trip_distance=0.0, fare_amount=0.0, tip_amount=0.0)])
    row = prepare_silver(frame).first()
    assert row.fare_per_mile is None
    assert row.tip_pct is None


def test_assert_columns_catches_drift(bronze_frame):
    with pytest.raises(SchemaValidationError):
        assert_columns(bronze_frame, SILVER_COLUMNS, "test")
    assert set(DERIVED_COLUMNS).issubset(set(SILVER_COLUMNS))
