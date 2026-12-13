"""Month arithmetic, path building and the config object."""

from __future__ import annotations

from datetime import date

import pytest

from tlc_pipeline.config import (
    PipelineConfig,
    month_bounds,
    month_for_run_date,
    parse_month,
    paths,
)


@pytest.mark.parametrize(
    "raw,expected",
    [("2024-01", "2024-01"), ("2024-1", "2024-01"), (" 2023-12 ", "2023-12")],
)
def test_parse_month_normalises(raw, expected):
    assert parse_month(raw) == expected


@pytest.mark.parametrize("raw", ["2024-13", "2024-00", "2024", "", "January", "2024-01-01"])
def test_parse_month_rejects_bad_input(raw):
    with pytest.raises(ValueError):
        parse_month(raw)


def test_month_bounds_handles_december():
    assert month_bounds("2024-12") == (date(2024, 12, 1), date(2025, 1, 1))
    assert month_bounds("2024-02") == (date(2024, 2, 1), date(2024, 3, 1))


def test_month_for_run_date_is_previous_month():
    assert month_for_run_date("2024-03-15") == "2024-02"
    assert month_for_run_date("2024-01-05") == "2023-12"


def test_paths_are_under_one_root_and_tolerate_a_trailing_slash():
    lake = paths("/tmp/lake/")
    assert lake["bronze"] == "/tmp/lake/bronze"
    assert lake["meta"] == "/tmp/lake/_meta"
    with pytest.raises(ValueError):
        paths("")


def test_config_derives_every_path_from_the_root():
    config = PipelineConfig(storage_root="/tmp/lake", source_month="2024-01", run="20240101T000000Z")
    assert config.source_file == "/tmp/lake/landing/yellow_tripdata_2024-01.parquet"
    assert config.zone_lookup == "/tmp/lake/landing/taxi_zone_lookup.csv"
    assert config.bronze_table == "/tmp/lake/bronze/yellow_trips_raw"
    assert config.rejected_table == "/tmp/lake/dq/rejected_trips"
    assert config.batch_id == "2024-01-20240101T000000Z"


def test_config_normalises_month_and_requires_a_root():
    assert PipelineConfig(storage_root="/tmp/lake", source_month="2024-1").source_month == "2024-01"
    with pytest.raises(ValueError):
        PipelineConfig(storage_root="", source_month="2024-01")
