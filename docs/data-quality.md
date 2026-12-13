# Data quality

Every rule lives in one place: `src/tlc_pipeline/quality.py`. This file explains
what the rules mean, what a rejection looks like, and how to add one.

## How a row is judged

The rules are an ordered list. A row is checked against them in order and is
rejected by the **first** rule it fails, so every rejected row has exactly one
reason. That is the same set of rows the previous version dropped, but each row
is now written down with its reason instead of disappearing.

A rule passes only when its condition is **TRUE**. A null is a failure, which is
what `df.filter(condition)` did implicitly before: a null `fare_amount` was
silently dropped. Now it lands in `dq.rejected_trips` with the reason
`fare amount is negative or null`.

| Rule | Condition | Why |
| --- | --- | --- |
| `pickup_not_null` | `pickup_ts IS NOT NULL` | a trip needs a start |
| `dropoff_not_null` | `dropoff_ts IS NOT NULL` | and an end |
| `dropoff_after_pickup` | `dropoff_ts > pickup_ts` | negative duration is a meter or clock error |
| `duration_1_to_360_minutes` | `trip_duration_min BETWEEN 1 AND 360` | under a minute or over six hours is not a metered NYC taxi trip |
| `distance_over_0_under_200_miles` | `trip_distance_mi > 0 AND <= 200` | zero distance is a cancelled trip, 200+ miles is not a taxi ride |
| `passengers_0_to_8` | `passenger_count IS NULL OR BETWEEN 0 AND 8` | the meter records up to 8; nulls are kept |
| `fare_not_negative` | `fare_amount >= 0` | refunds and disputes are recorded elsewhere |
| `total_not_negative` | `total_amount >= 0` | same |
| `pickup_zone_present` | `pickup_zone_id IS NOT NULL` | a trip with no pickup zone cannot be mapped |
| `pickup_inside_source_month` | `pickup_date` inside `YYYY-MM` | real TLC files contain stray records from other months |
| `duplicate_trip_removed` | first row per natural key | TLC has no trip id, so a documented key is used |

The thresholds are deliberately loose. The rules remove records that cannot be a
taxi trip, not records that are merely unusual.

## Duplicates

There is no official trip id in TLC data. The natural key is
`vendor_id, pickup_ts, dropoff_ts, pickup_zone_id, dropoff_zone_id,
total_amount`: the columns that describe the trip itself. Two genuine trips
identical on all of them are indistinguishable in this dataset, so the key is a
documented approximation, not a fact.

When several rows share a key, the survivor is chosen by a fixed ordering
(`pickup_ts, dropoff_ts, total_amount, trip_distance_mi, fare_amount`), so a
re-run keeps the same row instead of an arbitrary one.

## What comes out

| Table | Grain | Use |
| --- | --- | --- |
| `silver.yellow_trips` | one row per accepted trip | everything downstream |
| `dq.rejected_trips` | one row per rejected trip, plus `_reject_rule` and `_reject_reason` | "why is this row missing", reviewing a rule change |
| `dq.rule_counts` | one row per rule per month: `rows_before`, `rows_dropped` | a monthly rejection rate you can alert on |

For one month the identity `silver rows + rejected rows = bronze rows` holds, and
`tests/test_quality.py` asserts it.

## Adding a rule

1. Add a `Rule(name, condition, reason)` to `DQ_RULES` in `quality.py`. The
   condition must use silver column names (`pickup_ts`, not
   `tpep_pickup_datetime`); `test_rule_conditions_name_silver_columns_only`
   fails if it does not.
2. Add the case to `tests/test_quality.py`: one row that fails it, assert the
   reason.
3. Re-run silver for the affected months. `dq.rejected_trips` shows exactly which
   rows the new rule took out, and `dq.rule_counts` shows how many.
