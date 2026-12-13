# Architecture notes

The README covers what each layer is for. This file covers the parts you only
care about when you change the pipeline: the contract between layers, how a
re-run stays safe, and where the code lives.

## Where the code lives

```
src/tlc_pipeline/        the logic, importable and unit tested
  config.py              widgets -> PipelineConfig, month arithmetic, paths
  schema.py              column contracts, casts, derived measures
  quality.py             the rules, the rejects, the per-rule counts
  delta_io.py            reads and writes, one helper per idempotency contract
  observability.py       structured logs and the run log table
  pipeline.py            run_bronze / run_silver / run_gold
  secrets.py             secret scope + managed identity helpers
notebooks/               thin Databricks wrappers: widgets -> one run_* call
tests/                   pytest suite over the package (no cluster needed)
```

The notebooks are deliberately thin. Everything that could be wrong is in a
module a test can call, and `notebooks/00_common.py` only resolves widgets and
puts `src/` on `sys.path`.

## Layer contracts

Each layer only promises what the next layer needs. Change a contract and you
know exactly which notebook to re-run.

**Landing** (`<root>/landing/yellow_tripdata_YYYY-MM.parquet`)

* One file per month, exactly as TLC published it.
* No promise about columns: the schema changes between years.

**Bronze** (`<root>/bronze/yellow_trips_raw`)

* Every landing row, unchanged, plus `source_month` (string `YYYY-MM`),
  `_source_file`, `_ingested_at`, `_run_id`.
* Partitioned by `source_month`. One partition = one month.
* Written with `replaceWhere source_month = 'YYYY-MM'`.
* Promise: one bronze row per source row, no filtering, ever. The notebook
  refuses a file that is missing a column every TLC month has had
  (`schema.REQUIRED_BRONZE_COLUMNS`), so a wrong file fails loudly instead of
  writing a broken table.

**Silver** (`<root>/silver/yellow_trips`)

* Stable snake_case names (`pickup_ts`, `dropoff_zone_id`, ...) and types:
  timestamps as `timestamp`, money and distance as `double`, ids as `int`.
  `schema.SILVER_COLUMNS` is the contract and `assert_columns` enforces it after
  every transformation.
* Derived: `trip_duration_min`, `avg_speed_mph`, `tip_pct`, `fare_per_mile`,
  `pickup_date`, `pickup_month`, `pickup_hour`, `day_of_week_num` (ISO, Monday =
  1), `is_weekend`.
* Clean: only rows that passed every rule in `quality.DQ_RULES`, deduplicated on
  `quality.NATURAL_KEY`.
* Partitioned by `pickup_date`, written with `replaceWhere pickup_month = 'YYYY-MM'`.
* Promise: `pickup_date` is never null and always inside `pickup_month`, and
  every rejected row is in `dq.rejected_trips` with the rule that removed it.

**Quality** (`<root>/dq`)

* `rule_counts`: one row per rule per month with `rows_before` and
  `rows_dropped`, so a rising rejection rate is visible instead of silent.
* `rejected_trips`: the rejected rows themselves, with `_reject_rule` and
  `_reject_reason`. Same columns as silver plus the two reason columns.
* Promise: for one month, `silver rows + rejected rows = bronze rows`.

**Gold** (`<root>/gold`)

* `fact_trips`: one row per trip, keys and measures only, partitioned by
  `pickup_date`, `replaceWhere source_month`.
* `dim_date`, `dim_zone`, `dim_vendor`, `dim_payment_type`: one row per member,
  every one of them containing a `-1` unknown member, upserted with `MERGE`
  (SCD1).
* `daily_zone_revenue`: `source_month` x `pickup_date` x `pickup_zone_key`,
  built from the same fact DataFrame that is written, so it cannot disagree with
  the fact table.
* Promise: `fact_trips` joins to every dimension on its key with no fan-out
  (each dimension key is unique), and its row count equals the silver row count
  for the month. Both are checked by `run_gold`, which fails the run if they
  disagree.

## Why `replaceWhere` and not dynamic partition overwrite

Dynamic partition overwrite replaces only the partitions **present in the
batch**. That is idempotent for rows that keep existing and wrong for rows that
stop existing: if a rule change (or a corrected source file) means one day no
longer produces any rows, that day's old partition stays in the table forever,
and the month silently holds a mix of old and new logic.

`replaceWhere <month column> = 'YYYY-MM'` replaces the whole logical slice,
including partitions the new batch does not contain. Delta also refuses the
write if any row violates the predicate, which catches a filter bug instead of
writing the wrong month into the table.

The cost is that `replaceWhere` on a non-partition column has to look at file
metadata rather than prune directories. For one month per table that is
irrelevant; at hundreds of months it is worth partitioning by month as well.

All of this is tested in `tests/test_delta_io.py`, including the case that
dynamic overwrite gets wrong.

## Re-run behaviour

| Situation | What happens |
| --- | --- |
| ADF copy failed halfway | Re-run the pipeline. The landed-file check skips files that completed, the copy retries twice at 60s, and the next copy overwrites a half-written file. |
| Bronze succeeded, silver failed | Re-run silver. It reads the same bronze partition and replaces the same month. |
| Gold failed after silver succeeded | Re-run gold. Dimensions are `MERGE`d, facts and the aggregate are replaced per month. |
| The month was re-published upstream | `forceReload = true` on the ADF pipeline, then re-run bronze, silver and gold for the month. The bronze partition is replaced, not appended. |
| A rule changed | Re-run silver and gold for the affected months. Stale partitions are removed by `replaceWhere`, and `dq.rejected_trips` shows exactly which rows the new rule took out. |
| Two months run concurrently | Safe at the partition level, but they share the `_meta/run_log` append and the dimension `MERGE`. Run months sequentially; the ADF `ForEach` is already `isSequential: true`. |

## Cost and scale notes

* Everything is batch. A month is one file, and a recent month is roughly 3-4
  million rows, so a single-node-friendly job still finishes; a real cluster is
  the honest answer for five years of history.
* ADF's binary copy is cheap: it moves bytes, it does not parse parquet.
* Silver does the quality pass in **one** aggregation instead of one scan per
  rule. The earlier version counted before and after each of ten rules, which is
  twenty full scans of the month plus the write. The rules are now evaluated per
  row into a single "first failing rule" column and counted in one pass, so a
  month is read three times instead of twenty-one. On the 50,000-row sample the
  wall time barely moves (45.8s against 44.2s before) because job overhead, not
  data volume, dominates at that size; the saving scales with the month.
* `avg_speed_mph` and `tip_pct` are computed once in silver instead of in every
  downstream query.
* `daily_zone_revenue` exists so a dashboard does not scan the fact table for a
  common question.
* Daily partitions produce one file per day per table: about 31 files a month.
  At five years of history that is where `OPTIMIZE` and possibly
  `ZORDER BY pickup_zone_id` on the fact table come in. A deliberate "not yet".

## Not done yet

* No orchestration-as-code: the three notebooks are run by hand, by a Databricks
  Workflow you create in the UI, or by the optional ADF Notebook activities.
* No incremental strategy beyond "one month at a time". A late correction inside
  a month is handled by re-running the month: correct, but not cheap at scale.
* No schema-drift alerting: bronze accepts new columns via `mergeSchema`, and
  silver ignores unknown ones. A new column that matters needs a deliberate
  change to `schema.TYPED_COLUMNS`.
