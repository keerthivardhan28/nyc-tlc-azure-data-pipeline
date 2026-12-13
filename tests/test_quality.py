"""The quality rules: one reason per rejected row, counts that add up."""

from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.sql import functions as F

from tlc_pipeline.quality import (
    REJECT_REASON_COLUMN,
    REJECT_RULE_COLUMN,
    apply_rules,
    counts_frame,
    deduplicate,
    rules_for_month,
)
from tlc_pipeline.schema import SILVER_COLUMNS, prepare_silver
from tests.conftest import clean_row


def test_rule_conditions_name_silver_columns_only():
    """Regression: the rules used to reference bronze names (tpep_*, PULocationID).

    That only resolved through Spark's fallback on a plain projection and broke as
    soon as the frame was materialised. Every condition must be silver-only.
    """
    for rule in rules_for_month("2024-01"):
        for bronze_only in ("tpep_", "PULocationID", "DOLocationID", "VendorID", "RatecodeID", "trip_distance "):
            assert bronze_only not in rule.condition, f"{rule.name} references {bronze_only}"


def test_every_rule_has_a_human_reason():
    for rule in rules_for_month("2024-01"):
        assert rule.reason and rule.reason != rule.name


def test_clean_rows_all_survive(make_bronze):
    result = apply_rules(prepare_silver(make_bronze([clean_row(index) for index in range(5)])), "2024-01")
    assert (result.rows_in, result.rows_out, result.rows_rejected) == (5, 5, 0)
    assert all(count.rows_dropped == 0 for count in result.counts)


@pytest.mark.parametrize(
    "overrides,rule",
    [
        ({"tpep_pickup_datetime": None}, "pickup_not_null"),
        ({"tpep_dropoff_datetime": None}, "dropoff_not_null"),
        ({"tpep_dropoff_datetime": datetime(2024, 1, 1, 7, 0)}, "dropoff_after_pickup"),
        ({"tpep_dropoff_datetime": datetime(2024, 1, 1, 20, 0)}, "duration_1_to_360_minutes"),
        ({"trip_distance": 0.0}, "distance_over_0_under_200_miles"),
        ({"trip_distance": 500.0}, "distance_over_0_under_200_miles"),
        ({"passenger_count": 12}, "passengers_0_to_8"),
        ({"fare_amount": -5.0}, "fare_not_negative"),
        ({"fare_amount": None}, "fare_not_negative"),
        ({"total_amount": -1.0}, "total_not_negative"),
        ({"PULocationID": None}, "pickup_zone_present"),
        (
            {
                "tpep_pickup_datetime": datetime(2023, 11, 1, 8, 0),
                "tpep_dropoff_datetime": datetime(2023, 11, 1, 8, 20),
            },
            "pickup_inside_source_month",
        ),
    ],
)
def test_each_rule_rejects_its_row_with_a_reason(make_bronze, overrides, rule):
    result = apply_rules(prepare_silver(make_bronze([clean_row(0), clean_row(1, **overrides)])), "2024-01")
    assert result.rows_out == 1
    assert result.counts_by_rule[rule] == 1

    rejected = result.rejected.first()
    assert rejected[REJECT_RULE_COLUMN] == rule
    assert rejected[REJECT_REASON_COLUMN]
    assert rejected["_reject_reason"] != rule


def test_a_null_is_a_failure_not_a_silent_pass(make_bronze):
    """The old code filtered with the condition, so a null row disappeared. It now
    lands in the rejects table with a reason."""
    result = apply_rules(prepare_silver(make_bronze([clean_row(0, fare_amount=None)])), "2024-01")
    assert result.rows_out == 0
    assert result.rejected.count() == 1


def test_duplicates_are_removed_once_and_recorded(make_bronze):
    rows = [clean_row(0), clean_row(0), clean_row(1)]
    result = apply_rules(prepare_silver(make_bronze(rows)), "2024-01")
    assert result.rows_out == 2
    assert result.duplicates_removed == 1
    assert result.counts_by_rule["duplicate_trip_removed"] == 1
    duplicate = result.rejected.filter(F.col(REJECT_RULE_COLUMN) == "duplicate_trip_removed").first()
    assert "duplicate" in duplicate[REJECT_REASON_COLUMN]


def test_deduplicate_keeps_one_row_per_natural_key(bronze_frame):
    prepared = prepare_silver(bronze_frame)
    unique, duplicates = deduplicate(prepared)
    assert unique.count() == 6 and duplicates.count() == 0


def test_counts_are_cumulative_and_add_up(make_bronze):
    rows = [clean_row(0), clean_row(1, fare_amount=-1.0), clean_row(2, trip_distance=0.0), clean_row(3)]
    result = apply_rules(prepare_silver(make_bronze(rows)), "2024-01")
    assert (result.rows_in, result.rows_out, result.rows_rejected) == (4, 2, 2)
    assert sum(count.rows_dropped for count in result.counts) == result.rows_rejected

    running = result.rows_in
    for count in result.counts:
        assert count.rows_before == running, f"{count.rule} does not continue the sequence"
        running -= count.rows_dropped
    assert running == result.rows_out


def test_valid_frame_drops_the_reject_columns(make_bronze):
    result = apply_rules(prepare_silver(make_bronze([clean_row(0)])), "2024-01")
    assert REJECT_RULE_COLUMN not in result.valid.columns
    assert REJECT_REASON_COLUMN not in result.valid.columns
    assert list(result.valid.columns) == list(SILVER_COLUMNS)


def test_rejected_frame_carries_the_silver_contract_plus_reasons(make_bronze):
    result = apply_rules(prepare_silver(make_bronze([clean_row(0, fare_amount=-1.0)])), "2024-01")
    assert set(result.rejected.columns) == set(SILVER_COLUMNS) | {REJECT_RULE_COLUMN, REJECT_REASON_COLUMN}


def test_rules_run_on_a_materialised_frame(make_bronze):
    """Caching materialises the plan; bronze column names are no longer reachable."""
    prepared = prepare_silver(make_bronze([clean_row(0), clean_row(1, fare_amount=-1.0)])).cache()
    assert prepared.count() == 2
    try:
        result = apply_rules(prepared, "2024-01")
        assert (result.rows_in, result.rows_out) == (2, 1)
    finally:
        prepared.unpersist()


def test_null_metrics_are_recorded_per_critical_column(make_bronze):
    rows = [clean_row(0), clean_row(1, passenger_count=None), clean_row(2, DOLocationID=None)]
    result = apply_rules(prepare_silver(make_bronze(rows)), "2024-01")
    assert result.null_metrics["passenger_count"] == 1
    assert result.null_metrics["dropoff_zone_id"] == 1
    assert result.null_metrics["pickup_zone_id"] == 0


def test_counts_frame_matches_the_table_contract(spark, make_bronze):
    result = apply_rules(prepare_silver(make_bronze([clean_row(0)])), "2024-01")
    frame = counts_frame(spark, result, "2024-01", "RUN1")
    assert frame.columns == ["rule", "rows_before", "rows_dropped", "source_month", "run_id", "logged_at"]
    assert frame.count() == len(rules_for_month("2024-01")) + 1
