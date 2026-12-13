#!/usr/bin/env python3
"""Run the Databricks notebooks in this repo on a laptop and print the numbers.

The three notebooks are Databricks source files. This script executes their own
code in a local PySpark + Delta session instead of rewriting the logic:

* it strips the Databricks-only directives (`# MAGIC %md` cells and
  `# COMMAND ----------` separators, and the `# MAGIC %run ./00_common` line,
  because 00_common is executed first)
* it provides a minimal `dbutils.widgets` stub so the notebook parameters can be
  passed on the command line
* it maps `display()` to `DataFrame.show()`

It is a test harness, not part of the pipeline: nothing in the notebooks knows
it exists, and every transformation, rule, join and write you see comes from the
notebook files and the `src/tlc_pipeline` package they import.

Requires Java 11+ and:

    pip install -r requirements-dev.txt

Example:

    python scripts/generate_sample_data.py --month 2024-01 --rows 50000 --out local_lake/landing
    python scripts/download_tlc_data.py --zone-lookup-only --out local_lake/landing
    python scripts/run_local.py --source-month 2024-01 --storage-root local_lake

The first run downloads the Delta Lake jars, so it takes a minute longer than the
runs after it.
"""

from __future__ import annotations

import argparse
import json
import sys
import traceback
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

NOTEBOOKS = ["00_common.py", "01_bronze_ingest.py", "02_silver_transform.py", "03_gold_star_schema.py"]


class WidgetStub:
    """Stands in for dbutils.widgets: values come from the command line."""

    def __init__(self, values: dict[str, str]) -> None:
        self.values = dict(values)

    def text(self, name: str, default: str, label: str | None = None) -> None:
        self.values.setdefault(name, default)

    def get(self, name: str) -> str:
        return self.values.get(name, "")


class DbutilsStub:
    def __init__(self, values: dict[str, str]) -> None:
        self.widgets = WidgetStub(values)


def display(obj, *args, **kwargs) -> None:
    try:
        obj.show(8, truncate=False)
    except Exception as error:  # noqa: BLE001 - display() is only for humans here
        print(f"[display] {error}")


def run_notebook(path: Path, scope: dict) -> None:
    """Execute a Databricks notebook file in the given scope, minus the directives."""
    lines = []
    for line in path.read_text().splitlines():
        if line.startswith("# MAGIC"):
            continue
        if line.strip().startswith("# COMMAND ----------"):
            continue
        lines.append(line)
    scope.setdefault("__file__", str(path))
    exec(compile("\n".join(lines), str(path), "exec"), scope)  # noqa: S102 - deliberate


def summarise(spark, storage_root: str, source_month: str) -> dict:
    from pyspark.sql import functions as F

    from tlc_pipeline.config import PipelineConfig, paths

    lake = paths(storage_root)

    def load(path: str):
        return spark.read.format("delta").load(path)

    bronze = load(f"{lake['bronze']}/yellow_trips_raw").filter(F.col("source_month") == source_month)
    silver = load(f"{lake['silver']}/yellow_trips").filter(F.col("pickup_month") == source_month)
    dq = load(f"{lake['dq']}/rule_counts").filter(F.col("source_month") == source_month)
    rejected = load(f"{lake['dq']}/rejected_trips").filter(F.col("source_month") == source_month)
    fact = load(f"{lake['gold']}/fact_trips").filter(F.col("source_month") == source_month)
    zones = load(f"{lake['gold']}/dim_zone")
    run_log = load(f"{lake['meta']}/run_log")

    rules = [
        {"rule": row.rule, "rows_before": row.rows_before, "rows_dropped": row.rows_dropped}
        for row in dq.orderBy(F.asc("logged_at"), F.asc("rule")).collect()
    ]
    top = (
        fact.alias("f")
        .join(zones.alias("z"), F.col("f.pickup_zone_key") == F.col("z.zone_key"))
        .groupBy("z.zone", "z.borough")
        .agg(F.count("*").alias("trips"))
        .orderBy(F.desc("trips"))
        .limit(1)
        .collect()
    )
    return {
        "source_month": source_month,
        "bronze_rows": bronze.count(),
        "silver_rows": silver.count(),
        "rows_rejected": rejected.count(),
        "rows_dropped_total": sum(rule["rows_dropped"] for rule in rules),
        "rules": rules,
        "rejected_by_rule": {
            row["_reject_rule"]: row["count"]
            for row in rejected.groupBy("_reject_rule").count().orderBy("_reject_rule").collect()
        },
        "fact_rows": fact.count(),
        "distinct_pickup_zones_in_fact": fact.select("pickup_zone_key").distinct().count(),
        "dim_zone_rows": zones.count(),
        "dim_date_rows": load(f"{lake['gold']}/dim_date").count(),
        "dim_vendor_rows": load(f"{lake['gold']}/dim_vendor").count(),
        "dim_payment_type_rows": load(f"{lake['gold']}/dim_payment_type").count(),
        "daily_zone_revenue_rows": load(f"{lake['gold']}/daily_zone_revenue").count(),
        "run_log_rows": run_log.count(),
        "run_log_statuses": [
            {"layer": row.layer, "status": row.status, "rows_in": row.rows_in, "rows_out": row.rows_out}
            for row in run_log.orderBy(F.asc("logged_at")).collect()
        ],
        "top_pickup_zone": (
            {"zone": top[0]["zone"], "borough": top[0]["borough"], "trips": top[0]["trips"]} if top else None
        ),
        "batch_id": PipelineConfig(storage_root=storage_root, source_month=source_month).batch_id,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--storage-root", default="local_lake", help="lake root on disk (default: local_lake)")
    parser.add_argument("--source-month", default="2024-01", help="month to process, YYYY-MM (default: 2024-01)")
    parser.add_argument("--run-date", default="", help="run date, YYYY-MM-DD (default: today)")
    parser.add_argument("--landing-path", default="", help="folder with the raw parquet (default: <storage-root>/landing)")
    parser.add_argument("--zone-lookup-path", default="", help="taxi_zone_lookup.csv (default: <storage-root>/landing/taxi_zone_lookup.csv)")
    parser.add_argument("--summary-only", action="store_true", help="do not run the notebooks, only summarise an existing lake")
    args = parser.parse_args()

    storage_root = str(Path(args.storage_root).resolve())
    landing = args.landing_path or f"{storage_root}/landing"
    source_file = Path(landing) / f"yellow_tripdata_{args.source_month}.parquet"
    if not args.summary_only and not source_file.exists():
        print(f"missing input: {source_file}")
        print("run scripts/generate_sample_data.py or scripts/download_tlc_data.py first (see the README)")
        return 2

    from tlc_pipeline.spark import local_spark_session

    spark = local_spark_session(app_name="tlc-local")
    spark.sparkContext.setLogLevel("ERROR")

    if not args.summary_only:
        scope = {
            "spark": spark,
            "display": display,
            "__name__": "__main__",
            "dbutils": DbutilsStub(
                {
                    "run_date": args.run_date,
                    "source_month": args.source_month,
                    "storage_root": storage_root,
                    "landing_path": args.landing_path,
                    "zone_lookup_path": args.zone_lookup_path,
                }
            ),
        }
        for name in NOTEBOOKS:
            print(f"\n===== running {name} =====", flush=True)
            run_notebook(REPO_ROOT / "notebooks" / name, scope)
            print(f"===== finished {name} =====", flush=True)

    summary = summarise(spark, storage_root, args.source_month)
    print("\n===== summary =====")
    print(json.dumps(summary, indent=2))
    spark.stop()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        raise SystemExit(1)
