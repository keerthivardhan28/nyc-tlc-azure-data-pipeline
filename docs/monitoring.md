# Monitoring

Two things come out of every run: structured log lines and a row in
`<root>/_meta/run_log`. Both are cheap, and between them they answer "did this
month load, how long did it take, and what did it remove".

## Structured logs

Every layer emits JSON lines to stdout (which Databricks captures per task, and
`scripts/run_local.py` prints):

```json
{"batch_id": "2024-01-20261214T013000Z", "event": "layer_succeeded", "layer": "silver",
 "rows_in": 50250, "rows_out": 48750, "rows_rejected": 1500, "source_month": "2024-01",
 "duration_seconds": 22.4, "run_id": "20261214T013000Z", "ts": "..."}
```

`batch_id` is `<month>-<run_id>`, so one grep finds everything a single run did
across the three layers.

## The run log table

`<root>/_meta/run_log`, one row per layer per run, including failures:

| Column | Meaning |
| --- | --- |
| `logged_at`, `started_at`, `finished_at`, `duration_seconds` | when, and how long |
| `layer` | `bronze`, `silver`, `gold` |
| `status` | `SUCCEEDED` or `FAILED` |
| `source_month`, `batch_id`, `run_id` | which month, which run |
| `rows_in`, `rows_out`, `rows_rejected` | the numbers the layer moved |
| `error` | the exception message when `status = FAILED` |
| `notes` | source file, duplicate count, or a short summary |

A failure is logged before the exception is re-raised, so a failed run never
looks like a run that never happened.

## What to alert on

These are the checks worth wiring to an alert; the SQL works on Databricks SQL
against the path-based tables.

```sql
-- 1. a layer failed in the last day
SELECT layer, source_month, error, logged_at
FROM delta.`/path/to/_meta/run_log`
WHERE status = 'FAILED' AND logged_at > current_timestamp() - INTERVAL 1 DAY;

-- 2. the expected month did not load today
SELECT source_month, max(logged_at) AS last_success
FROM delta.`/path/to/_meta/run_log`
WHERE layer = 'gold' AND status = 'SUCCEEDED'
GROUP BY source_month
HAVING max(logged_at) < current_timestamp() - INTERVAL 2 DAY;

-- 3. a rule suddenly removes a much larger share of the month
SELECT source_month, rule, rows_before, rows_dropped,
       round(100.0 * rows_dropped / nullif(rows_before, 0), 2) AS pct_dropped
FROM delta.`/path/to/dq/rule_counts`
WHERE rows_dropped > 0
ORDER BY pct_dropped DESC;

-- 4. a layer got much slower than its usual run
SELECT layer, source_month, duration_seconds, logged_at
FROM delta.`/path/to/_meta/run_log`
WHERE status = 'SUCCEEDED'
ORDER BY duration_seconds DESC
LIMIT 10;
```

Null metrics per critical column are in the `layer_succeeded` log line's
`null_metrics` field of the silver run (they are logged, not written to a table,
to keep the write count down).

## What this does not do yet

* No dashboard, no alert definitions in code: the queries above are the input to
  one, not a replacement.
* No per-row lineage from a fact row back to the source file. Bronze carries
  `_source_file` and `_run_id`; silver carries `_bronze_run_id`, so a trip can be
  traced back one layer at a time.
* No SLA tracking: `duration_seconds` is recorded, but nothing compares it to a
  target.
