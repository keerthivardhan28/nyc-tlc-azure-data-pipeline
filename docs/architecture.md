# Architecture notes

The README covers what each layer is for. This file covers the parts you only
care about when you change the pipeline: contracts between layers, partitioning,
re-run behaviour, and known limits.

## Layer contracts

Each layer only promises what the next layer needs. Change a contract and you
know exactly which notebook to re-run.

**Landing** (`<root>/landing/yellow/yellow_tripdata_YYYY-MM.parquet`)

* One file per month, exactly as TLC published it.
* No promise about columns: the schema changes between years.

**Bronze** (`<root>/bronze/yellow_trips_raw`)

* Every landing row, unchanged, plus `source_month` (string `YYYY-MM`),
  `_source_file`, `_ingested_at`, `_run_id`.
* Partitioned by `source_month`. One partition = one file.
* Promise: one row in bronze per row in the file. No filtering, ever.

**Silver** (`<root>/silver/yellow_trips`)

* Stable snake_case names: `pickup_ts`, `dropoff_ts`, `pickup_zone_id`,
  `dropoff_zone_id`, `fare_amount`, `total_amount`, ...
* Typed: timestamps as `timestamp`, money and distance as `double`, ids as `int`.
* Derived: `trip_duration_min`, `avg_speed_mph`, `tip_pct`, `fare_per_mile`,
  `pickup_date`, `pickup_month`, `pickup_hour`, `day_of_week_num` (ISO: Monday = 1),
  `is_weekend`.
* Clean: only rows that pass every rule in `02_silver_transform.py`, deduplicated
  on a documented natural key.
* Partitioned by `pickup_date`.
* Promise: `pickup_date` is never null and always inside `pickup_month`.

**Gold** (`<root>/gold`)

* `fact_trips`: one row per trip, keys and measures only, partitioned by
  `pickup_date`. `date_key` is `yyyyMMdd` as an int.
* `dim_date`, `dim_zone`, `dim_vendor`, `dim_payment_type`: one row per member,
  every one of them containing a `-1` unknown member.
* `daily_zone_revenue`: `pickup_date` x `pickup_zone_key`, rebuilt from
  `fact_trips` rather than from silver so it cannot disagree with the fact.
* Promise: `fact_trips` joins to every dimension on its key, with no fan-out
  (each dimension key is unique).

## Partitioning

| Layer | Partition column | Why |
| --- | --- | --- |
| Bronze | `source_month` | the unit of ingestion is one file |
| Silver | `pickup_date` | queries filter by date |
| Gold fact | `pickup_date` | same, plus partition-scoped overwrite |
| Gold aggregate | `pickup_date` | same |

Known limit: daily partitions produce one small file per day per table. One month
is about 31 files, which is fine; five years of daily partitions on a bigger feed
is where you would add `OPTIMIZE` (compaction) and possibly `ZORDER BY
pickup_zone_id` on the fact table. That is a deliberate "not yet", not an
oversight.

## Re-run behaviour

| Situation | What happens |
| --- | --- |
| ADF copy failed halfway | Re-run the pipeline. The landed-file check skips files that completed, and the copy is retried twice with a 60s interval. A half-written sink file is overwritten by the next copy. |
| Bronze succeeded, silver failed | Re-run silver. It reads the same bronze partition and rewrites the same `pickup_date` partitions. |
| Gold failed after silver succeeded | Re-run gold. Dimensions are `MERGE`d (so no duplicate members), facts and the aggregate are overwritten per partition. |
| The month was re-published upstream | Set `forceReload = true` on the ADF pipeline to re-copy the file, then re-run bronze, silver and gold for that month. |
| Two months run concurrently | Safe at the partition level, but they share the `_meta/run_log` append and the dimension `MERGE`. Run months sequentially; the ADF ForEach is already `isSequential: true`. |

## Cost and scale notes

* Everything is batch. A month is one file, and a recent month is roughly
  3-4 million rows, so a single-node-friendly job still finishes, but a real
  cluster is the honest answer for five years of history.
* ADF's binary copy is cheap: it moves bytes, it does not parse parquet.
* The Databricks side is where the compute cost is. `avg_speed_mph` and
  `tip_pct` are computed once in silver instead of in every downstream query for
  that reason.
* `daily_zone_revenue` exists so a dashboard does not scan the fact table for a
  common question.

## Not done yet

* No orchestration-as-code: the three notebooks are run by hand or by a
  Databricks Workflow you create in the UI.
* No automated tests. The transformation logic lives inside the notebooks, which
  makes it awkward to unit test; extracting it into a small `src/` package with
  pytest is the next refactor.
* No incremental strategy beyond "one month at a time". Late-arriving corrections
  within a month are handled by re-running the month, which is correct but not
  cheap at scale.
