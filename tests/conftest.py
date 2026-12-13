"""Shared fixtures: one local Spark session and a tiny TLC-shaped bronze frame."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

#: The real TLC yellow-taxi column names and types, as the download script gets them.
BRONZE_SCHEMA = (
    "VendorID int, tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, "
    "passenger_count int, trip_distance double, RatecodeID int, store_and_fwd_flag string, "
    "PULocationID int, DOLocationID int, payment_type int, fare_amount double, extra double, "
    "mta_tax double, tip_amount double, tolls_amount double, improvement_surcharge double, "
    "total_amount double, congestion_surcharge double, airport_fee double"
)
BRONZE_FIELDS = [field.strip().split()[0] for field in BRONZE_SCHEMA.split(",")]


@pytest.fixture(scope="session")
def spark():
    from tlc_pipeline.spark import local_spark_session

    session = local_spark_session(app_name="tlc-tests", master="local[1]", shuffle_partitions=2)
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def clean_row(index: int = 0, **overrides) -> tuple:
    """One row that passes every quality rule, with fields you can override."""
    pickup = datetime(2024, 1, 1, 8, 0) + timedelta(minutes=30 * index)
    row = {
        "VendorID": 1,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + timedelta(minutes=20),
        "passenger_count": 1,
        "trip_distance": 2.5,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "fare_amount": 12.5,
        "extra": 0.5,
        "mta_tax": 0.5,
        "tip_amount": 2.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 16.5,
        "congestion_surcharge": 2.5,
        "airport_fee": 0.0,
    }
    row.update(overrides)
    return tuple(row[field] for field in BRONZE_FIELDS)


@pytest.fixture
def make_bronze(spark):
    """Factory: rows -> a bronze frame with the audit columns the notebook adds."""
    from pyspark.sql import functions as F

    def build(rows, month: str = "2024-01"):
        frame = spark.createDataFrame(rows, BRONZE_SCHEMA)
        return (
            frame.withColumn("source_month", F.lit(month))
            .withColumn("_source_file", F.lit(f"yellow_tripdata_{month}.parquet"))
            .withColumn("_ingested_at", F.lit(datetime(2024, 2, 1, 0, 0)).cast("timestamp"))
            .withColumn("_run_id", F.lit("TESTRUN"))
        )

    return build


@pytest.fixture
def bronze_frame(make_bronze):
    return make_bronze([clean_row(index) for index in range(6)])
