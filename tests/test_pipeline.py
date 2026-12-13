"""End-to-end: the three layers on a tiny month, including the failure paths."""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from tlc_pipeline.config import PipelineConfig
from tlc_pipeline.errors import MissingSourceError
from tlc_pipeline.pipeline import run_bronze, run_gold, run_silver
from tests.conftest import BRONZE_SCHEMA, clean_row

ZONE_LOOKUP = (
    "LocationID,Borough,Zone,service_zone\n"
    "161,Manhattan,Midtown Center,Yellow Zone\n"
    "236,Manhattan,Upper East Side North,Yellow Zone\n"
    "132,Queens,JFK Airport,Airports\n"
)


@pytest.fixture
def lake(tmp_path, spark):
    """A lake root with one tiny month of landing data and a real zone lookup."""
    landing = tmp_path / "lake" / "landing"
    landing.mkdir(parents=True)
    rows = [clean_row(index) for index in range(5)] + [clean_row(5), clean_row(5), clean_row(6, fare_amount=-1.0)]
    spark.createDataFrame(rows, BRONZE_SCHEMA).write.parquet(str(landing / "yellow_tripdata_2024-01.parquet"))
    (landing / "taxi_zone_lookup.csv").write_text(ZONE_LOOKUP, encoding="utf-8")
    return tmp_path / "lake"


def config_for(lake, run: str = "RUN1") -> PipelineConfig:
    return PipelineConfig(storage_root=str(lake), source_month="2024-01", run_date="2024-02-01", run=run)


def test_all_three_layers_end_to_end(spark, lake):
    cfg = config_for(lake)

    bronze = run_bronze(spark, cfg)
    assert bronze.rows_out == 8

    silver = run_silver(spark, cfg)
    assert silver.rows_in == 8
    assert silver.rows_out == 6  # 5 clean + 1 survivor of the duplicate pair
    assert silver.rows_rejected == 2  # 1 duplicate + 1 negative fare
    assert silver.details["duplicates_removed"] == 1
    assert silver.details["rules"]["fare_not_negative"] == 1
    assert silver.details["rules"]["duplicate_trip_removed"] == 1

    gold = run_gold(spark, cfg)
    assert gold.rows_out == 6

    fact = spark.read.format("delta").load(f"{lake}/gold/fact_trips")
    assert fact.select("pickup_zone_key").distinct().count() == 1
    zones = spark.read.format("delta").load(f"{lake}/gold/dim_zone")
    assert zones.filter(F.col("zone_key") == -1).count() == 1
    assert spark.read.format("delta").load(f"{lake}/gold/dim_date").count() == 2  # 2024-01-01 + unknown
    assert spark.read.format("delta").load(f"{lake}/dq/rejected_trips").count() == 2
    assert spark.read.format("delta").load(f"{lake}/dq/rule_counts").count() == 11


def test_rerunning_silver_does_not_change_the_month(spark, lake):
    first = config_for(lake, "RUN1")
    run_bronze(spark, first)
    run_silver(spark, first)

    def counts():
        return tuple(
            spark.read.format("delta").load(f"{lake}/{name}").count()
            for name in ("bronze/yellow_trips_raw", "silver/yellow_trips", "dq/rejected_trips", "dq/rule_counts")
        )

    before = counts()
    run_silver(spark, config_for(lake, "RUN2"))
    assert counts() == before

    run_log = spark.read.format("delta").load(f"{lake}/_meta/run_log")
    assert run_log.select("batch_id").distinct().count() == 2
    assert run_log.filter(F.col("status") != "SUCCEEDED").count() == 0


def test_rerunning_gold_does_not_duplicate_facts_or_dimensions(spark, lake, make_bronze):
    """Gold twice over the same silver month: facts replaced, dimensions merged."""
    from tlc_pipeline.delta_io import write_month_replace
    from tlc_pipeline.schema import prepare_silver

    cfg = config_for(lake, "RUN1")
    silver = prepare_silver(make_bronze([clean_row(index) for index in range(5)]))
    write_month_replace(spark, silver, cfg.silver_table, "2024-01", column="pickup_month", partition_by="pickup_date")

    def counts():
        return tuple(
            spark.read.format("delta").load(f"{lake}/gold/{name}").count()
            for name in ("fact_trips", "daily_zone_revenue", "dim_zone", "dim_vendor", "dim_payment_type", "dim_date")
        )

    run_gold(spark, cfg)
    before = counts()
    run_gold(spark, config_for(lake, "RUN2"))
    assert counts() == before
    assert before[0] == 5


def test_missing_source_file_fails_with_guidance_and_a_failed_run_log_row(spark, tmp_path):
    cfg = PipelineConfig(storage_root=str(tmp_path / "empty"), source_month="2024-01", run_date="2024-02-01", run="FAIL1")
    with pytest.raises(MissingSourceError) as error:
        run_bronze(spark, cfg)
    assert "generate_sample_data.py" in str(error.value)

    run_log = spark.read.format("delta").load(cfg.run_log_table)
    row = run_log.first()
    assert row.status == "FAILED"
    assert row.layer == "bronze"
    assert "source file not found" in row.error


def test_silver_without_bronze_says_what_to_run(spark, tmp_path):
    cfg = PipelineConfig(storage_root=str(tmp_path / "lake"), source_month="2024-01", run_date="2024-02-01", run="FAIL2")
    with pytest.raises(MissingSourceError) as error:
        run_silver(spark, cfg)
    assert "01_bronze_ingest" in str(error.value)


def test_gold_without_a_zone_lookup_says_what_to_run(spark, lake):
    cfg = config_for(lake, "RUN3")
    run_bronze(spark, cfg)
    run_silver(spark, cfg)
    (lake / "landing" / "taxi_zone_lookup.csv").unlink()

    with pytest.raises(MissingSourceError) as error:
        run_gold(spark, cfg)
    assert "zone lookup not found" in str(error.value)


def test_a_failed_layer_can_be_recovered_by_rerunning_it(spark, lake):
    """Gold before silver fails and is logged; running the layers in order then works."""
    cfg = config_for(lake, "RUN4")
    run_bronze(spark, cfg)
    with pytest.raises(MissingSourceError):
        run_gold(spark, cfg)

    run_silver(spark, cfg)
    gold = run_gold(spark, cfg)
    assert gold.rows_out == 6

    run_log = spark.read.format("delta").load(cfg.run_log_table).orderBy("logged_at")
    statuses = [(row.layer, row.status) for row in run_log.collect()]
    assert statuses == [("bronze", "SUCCEEDED"), ("gold", "FAILED"), ("silver", "SUCCEEDED"), ("gold", "SUCCEEDED")]
