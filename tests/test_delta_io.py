"""Idempotency of the Delta writes: re-running a month must not duplicate or lose rows."""

from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.sql import functions as F

from tlc_pipeline.delta_io import read_delta, register_table, upsert, write_month_replace
from tlc_pipeline.errors import MissingSourceError
from tlc_pipeline.schema import prepare_silver
from tests.conftest import clean_row


def silver_frame(make_bronze, rows, month: str = "2024-01"):
    return prepare_silver(make_bronze(rows, month=month))


def feb_row(index: int = 0):
    pickup = datetime(2024, 2, 1, 8, 0)
    return clean_row(index, tpep_pickup_datetime=pickup, tpep_dropoff_datetime=datetime(2024, 2, 1, 8, 20))


def write_silver_month(spark, frame, path, month):
    write_month_replace(spark, frame, path, month, column="pickup_month", partition_by="pickup_date")


def test_writing_the_same_month_twice_does_not_duplicate(spark, tmp_path, make_bronze):
    frame = silver_frame(make_bronze, [clean_row(index) for index in range(3)])
    path = str(tmp_path / "silver")
    for _ in range(2):
        write_silver_month(spark, frame, path, "2024-01")
    assert read_delta(spark, path).count() == 3


def test_rewrite_removes_a_day_that_is_no_longer_produced(spark, tmp_path, make_bronze):
    """Dynamic partition overwrite leaves that day behind; replaceWhere does not."""
    day_one = [clean_row(0)]
    day_two = [clean_row(0, tpep_pickup_datetime=datetime(2024, 1, 2, 8, 0), tpep_dropoff_datetime=datetime(2024, 1, 2, 8, 20))]
    path = str(tmp_path / "silver")

    write_silver_month(spark, silver_frame(make_bronze, day_one + day_two), path, "2024-01")
    assert read_delta(spark, path).count() == 2

    write_silver_month(spark, silver_frame(make_bronze, day_one), path, "2024-01")
    assert read_delta(spark, path).count() == 1


def test_an_empty_batch_clears_the_month(spark, tmp_path, make_bronze):
    path = str(tmp_path / "silver")
    write_silver_month(spark, silver_frame(make_bronze, [clean_row(0)]), path, "2024-01")
    empty = silver_frame(make_bronze, [clean_row(0)]).limit(0)
    write_silver_month(spark, empty, path, "2024-01")
    assert read_delta(spark, path).count() == 0


def test_writing_one_month_leaves_the_other_month_alone(spark, tmp_path, make_bronze):
    path = str(tmp_path / "silver")
    january = silver_frame(make_bronze, [clean_row(0)], "2024-01")
    february = silver_frame(make_bronze, [feb_row(0)], "2024-02")

    write_silver_month(spark, january, path, "2024-01")
    write_silver_month(spark, february, path, "2024-02")
    write_silver_month(spark, january, path, "2024-01")

    table = read_delta(spark, path)
    assert table.filter(F.col("pickup_month") == "2024-01").count() == 1
    assert table.filter(F.col("pickup_month") == "2024-02").count() == 1


def test_upsert_overwrites_a_member_instead_of_duplicating(spark, tmp_path):
    path = str(tmp_path / "dim_vendor")
    upsert(spark, spark.createDataFrame([(1, "one"), (2, "two")], "vendor_key int, vendor_name string"), path, "vendor_key")
    upsert(spark, spark.createDataFrame([(2, "TWO"), (3, "three")], "vendor_key int, vendor_name string"), path, "vendor_key")

    rows = {row.vendor_key: row.vendor_name for row in read_delta(spark, path).collect()}
    assert rows == {1: "one", 2: "TWO", 3: "three"}


def test_upsert_creates_the_table_when_it_does_not_exist(spark, tmp_path):
    path = str(tmp_path / "dim_payment")
    upsert(spark, spark.createDataFrame([(1, "Credit card")], "payment_type_key int, payment_type_name string"), path, "payment_type_key")
    assert read_delta(spark, path).count() == 1


def test_read_delta_explains_a_missing_table(spark, tmp_path):
    with pytest.raises(MissingSourceError) as error:
        read_delta(spark, str(tmp_path / "nope"), hint="Run 01_bronze_ingest first.")
    assert "Run 01_bronze_ingest first." in str(error.value)


def test_register_table_is_not_fatal_without_a_catalog(spark, tmp_path, make_bronze):
    path = str(tmp_path / "silver")
    write_silver_month(spark, silver_frame(make_bronze, [clean_row(0)]), path, "2024-01")
    assert register_table(spark, "not_a_real_schema.some_table", path) in (True, False)
