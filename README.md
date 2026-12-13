# NYC TLC Trip Data - Azure Medallion Pipeline

An end-to-end batch pipeline over the public NYC taxi trip records: **Azure Data
Factory** lands the monthly parquet files in **ADLS Gen2**, **Databricks** and
**PySpark** clean and conform them through **bronze, silver and gold Delta
tables**, and the gold layer is a small star schema (`fact_trips` plus four
dimensions) that a BI tool can query directly.

The data is the NYC Taxi & Limousine Commission's yellow taxi trip records, the
same public dataset used in most data engineering courses, but here it is treated
like a production feed: schema drift, dirty rows, re-runs that must not duplicate
data, a rejects table that shows exactly which rows a rule removed, and a run log
that records every layer's status.

> **Status:** the code, notebooks, ADF templates and tests are complete. The three
> notebooks have been run end to end in local PySpark + Delta on a generated
> sample month, and the test suite runs against a local Spark session. They have
> **not** been run on Azure: there is no subscription behind this repository, so
> the ADF pipeline, the Key Vault wiring and the managed identity grants are
> reviewed configuration, not a tested deployment. [Results](#results) reports
> the local run on synthetic trips, labelled as such, and
> [What is validated](#what-is-validated-and-what-is-not) lists exactly what was run
> and what was not.

## Architecture

```mermaid
flowchart TD
    A["TLC parquet, one file per month"] -->|"ADF binary copy"| B["ADLS Gen2 landing"]
    B -->|"01_bronze_ingest"| C["bronze.yellow_trips_raw"]
    C -->|"02_silver_transform"| D["silver.yellow_trips"]
    C -->|"02_silver_transform"| R["dq.rejected_trips<br/>+ dq.rule_counts"]
    D -->|"03_gold_star_schema"| E["gold"]
    E --> F["fact_trips"]
    E --> G["dim_date, dim_zone,<br/>dim_vendor, dim_payment_type"]
    E --> H["daily_zone_revenue"]
    B -.->|"every layer writes"| L["_meta/run_log"]
```

In words: the TLC publishes one parquet file per month. ADF copies it into the
lake without parsing it. Databricks then reads that file once for bronze, and
each later layer reads only the layer before it, so a failure in silver never
means re-downloading anything. Every row that silver refuses lands in
`dq.rejected_trips` with the rule that refused it.

## Layers

| Layer | Table | What it holds | Written how |
| --- | --- | --- | --- |
| Landing | - | The raw parquet file, byte for byte as TLC published it | ADF binary copy |
| Bronze | `bronze.yellow_trips_raw` | Every source row, original column names, plus `source_month`, `_source_file`, `_ingested_at`, `_run_id` | Delta, `replaceWhere source_month` |
| Silver | `silver.yellow_trips` | Typed, renamed, cleaned, deduplicated, with derived measures | Delta, `replaceWhere pickup_month` |
| Quality | `dq.rejected_trips` | Every rejected row, with `_reject_rule` and `_reject_reason` | Delta, `replaceWhere source_month` |
| Quality | `dq.rule_counts` | Rows in and rows dropped per rule per month | Delta, `replaceWhere source_month` |
| Gold | `gold.fact_trips`, `gold.dim_*`, `gold.daily_zone_revenue` | Star schema and one aggregate | Delta, dimensions `MERGE`d, facts replaced per month |
| Ops | `_meta/run_log` | One row per layer per run: status, rows in and out, duration, error | Delta append |

## Repository layout

```
src/tlc_pipeline/         the logic, importable and unit tested
  config.py               month arithmetic, lake paths, PipelineConfig
  schema.py               column contracts, casts, derived measures
  quality.py              the rules, the rejects, the per-rule counts
  delta_io.py             reads and writes, one helper per idempotency contract
  observability.py        structured JSON logs and the run log table
  pipeline.py             run_bronze / run_silver / run_gold
  secrets.py              secret scope and managed identity helpers
notebooks/
  00_common.py            shared setup: widgets, imports
  01_bronze_ingest.py     raw file -> bronze Delta table
  02_silver_transform.py  clean, conform, validate, dedupe -> silver + dq
  03_gold_star_schema.py  star schema + daily zone aggregate
adf/
  linkedService/          HTTP source, ADLS Gen2 sink, Key Vault
  dataset/                binary source and sink datasets
  pipeline/pl_ingest_tlc_monthly.json
  README.md               how to import, and what you must fill in
scripts/
  download_tlc_data.py    download real monthly files (+ zone lookup)
  generate_sample_data.py synthetic month in the same schema, with dirty rows
  run_local.py            run the three notebooks on a laptop, print the counts
tests/                    pytest suite: rules, idempotency, failure paths, secrets
docs/
  architecture.md         layer contracts, partitioning, re-run behaviour
  data-quality.md         every rule, what a rejection is, how to add one
  security.md             where each secret lives, and what is unvalidated
  monitoring.md           log lines, run log, the queries worth alerting on
  adf-review.md           the ADF review: fixed, missing, how to verify
```

## Run it

### 1. Get a month of data

Real data (about 50 MB for a recent month, no credentials needed):

```bash
pip install -r requirements.txt
python scripts/download_tlc_data.py --month 2024-01
```

Or a small synthetic month with the same schema, if you want to skip the
download or you are offline:

```bash
python scripts/generate_sample_data.py --month 2024-01 --rows 50000
```

Either way you end up with `data/landing/yellow_tripdata_2024-01.parquet`, plus
`data/landing/taxi_zone_lookup.csv` if you downloaded the real data.

### 2. Put it somewhere Databricks can read

**Databricks Free Edition** is enough for the whole project (serverless compute,
no credit card) and needs no Azure subscription. Free Edition restricts outbound
internet, so upload the file instead of reading the URL:

1. In your workspace: **Catalog** -> your catalog -> **Create** -> **Volume**
   (for example `workspace.tlc.landing`).
2. Upload `yellow_tripdata_2024-01.parquet` and `taxi_zone_lookup.csv` into it.
3. Use `storage_root = /Volumes/workspace/tlc/landing` in every notebook.

**Azure**, if you have a subscription: create a storage account with hierarchical
namespace, a `landing` container, and run the ADF pipeline from `adf/` (see
`adf/README.md`). Then use
`storage_root = abfss://landing@<account>.dfs.core.windows.net`.

The notebooks import `tlc_pipeline`, so the repo has to be a **Git folder**
(Repos) in Databricks: the working directory is then the repo root and `src/` is
found automatically. If you imported the notebooks one by one instead, set the
environment variable `TLC_PIPELINE_SRC` to the absolute path of `src/`.

### 3. Run the notebooks in order

Import the three notebooks into Databricks, attach serverless compute, and set
the widgets on each one:

| Widget | Example | Notes |
| --- | --- | --- |
| `storage_root` | `/Volumes/workspace/tlc/landing` | required, the lake root |
| `run_date` | `2024-02-01` | defaults to today |
| `source_month` | `2024-01` | defaults to the month before `run_date` |
| `landing_path` | optional | defaults to `<storage_root>/landing` |
| `zone_lookup_path` | optional, gold only | defaults to `<storage_root>/landing/taxi_zone_lookup.csv` |

`01_bronze_ingest` -> `02_silver_transform` -> `03_gold_star_schema`. Re-running
any of them for the same month is safe; that is what the next section is about.

## Design decisions

**Why a medallion (bronze / silver / gold) instead of one job.** Each layer has
one job and one owner of a bug. Bronze keeps the source untouched, so when a
number looks wrong you can compare silver against exactly what TLC published.
Silver is the only place cleansing rules live, so the rules are reviewable in one
file. Gold is the only place joins and aggregation happen, so a BI question never
touches raw data.

**Why Delta Lake.** Three things this pipeline needs and plain parquet does not
give: `MERGE` for the dimensions, selective overwrite for idempotent re-runs, and
schema evolution when TLC adds a column. Delta also gives time travel, so a bad
silver write can be inspected before it is fixed.

**Why `replaceWhere` on the month, and not dynamic partition overwrite.**
Dynamic partition overwrite replaces only the partitions present in the batch,
which is wrong the moment a day stops producing rows: a rule change that removes
every trip on 5 January would leave 5 January's old rows in the table forever.
`replaceWhere pickup_month = '2024-01'` replaces the whole logical slice,
including partitions the new batch does not contain, and Delta refuses the write
if any row falls outside the predicate, so a filter bug cannot write the wrong
month. `tests/test_delta_io.py` tests exactly that case.

**How a failed run is re-run without duplicates.** The unit of work is one month,
and every write is month-scoped:

* Bronze replaces `source_month = '2024-01'`, leaving every other month alone.
* Silver, the rejects table, the DQ counts, the fact and the aggregate all
  replace their month the same way.
* Dimensions are `MERGE`d on their key, so a re-run updates a member instead of
  adding a second one.
* The ADF pipeline checks whether the file already landed and skips the copy
  unless `forceReload` is true, so a retried pipeline does not re-download.

The result: run the same month twice and you get the same tables, not double the
rows. `tests/test_pipeline.py` runs all three layers twice and compares the row
counts of nine tables.

**One source of truth for column names.** `src/tlc_pipeline/schema.py` defines the
bronze, typed and silver column lists, and `assert_columns` checks the frame
after every transformation. This replaced the older version's rules, which were
written against the raw bronze names (`tpep_pickup_datetime`) while filtering the
renamed frame: that resolves only through Spark's fallback on a plain projection
and fails as soon as the frame is cached, written and re-read, or built in a test.

**Schema drift is expected, not an error.** TLC added `airport_fee` in 2021 and
`cbd_congestion_fee` in 2025. Bronze is read and written with `mergeSchema`, and
silver reads the optional columns defensively (`optional("airport_fee")` returns
a typed null when the column is missing), so a 2019 file and a 2025 file can flow
through the same code. Numeric casts use `try_cast`, so a malformed value becomes
a null that the quality layer judges, instead of a job that dies mid-month.

**The unknown member.** Every dimension has a `-1` row ("Unknown"). A trip with a
null zone or an unmapped payment code still joins, so fact row counts never
change because of a join. Silent row loss in a star schema is very hard to notice
later.

**Quality rules are counted and kept.** `dq.rule_counts` records how many rows
each rule removed per month, and `dq.rejected_trips` keeps the rows themselves
with `_reject_rule` and `_reject_reason`. A rule that suddenly removes 30% of a
month is a source problem, and the rejected rows are how you tell a real source
problem from a rule that is too strict. `docs/data-quality.md` has the full list.

## Data quality rules (silver)

| Rule | Why |
| --- | --- |
| `pickup_not_null`, `dropoff_not_null` | a trip needs both timestamps |
| `dropoff_after_pickup` | negative duration means a meter or clock error |
| `duration_1_to_360_minutes` | under a minute or over six hours is not a metered NYC taxi trip |
| `distance_over_0_under_200_miles` | zero distance is a cancelled trip, 200+ miles is not a taxi ride |
| `passengers_0_to_8` | the meter records up to 8; nulls are kept and handled in gold |
| `fare_not_negative`, `total_not_negative` | refunds and disputes are recorded elsewhere, not as negative fares |
| `pickup_zone_present` | a trip with no pickup zone cannot be mapped |
| `pickup_inside_source_month` | real TLC files contain stray records from other months |
| `duplicate_trip_removed` | no official trip id exists, so a documented natural key is used |

Each row is rejected by the first rule it fails, so every rejected row has one
reason. A null is a failure, not a silent pass: a null `fare_amount` used to
disappear without a trace and now appears in `dq.rejected_trips`.

## Tests

```bash
pip install -r requirements-dev.txt
python -m pytest
```

75 tests, all against a local Spark + Delta session, no cluster and no Azure:

| File | What it covers |
| --- | --- |
| `tests/test_config.py` | month arithmetic, path building, config validation |
| `tests/test_schema.py` | column contracts, casts, derived measures, malformed values |
| `tests/test_quality.py` | every rule fires and records its reason, nulls, duplicates, counts add up, rules work on a materialised frame |
| `tests/test_delta_io.py` | re-run does not duplicate, a dropped day is removed, months are isolated, `MERGE` is SCD1 |
| `tests/test_pipeline.py` | all three layers end to end, re-runs, missing file, missing zone lookup, recovery after a failed layer |
| `tests/test_secrets.py` | secret resolution and the "never hardcode it" error |
| `tests/test_no_secrets.py` | no token, key, connection string or SAS signature in any tracked file |

The suite takes about six minutes on one machine, mostly Spark session startup and
Delta commits rather than data volume. No cluster, no Azure account, no network
access is needed.

## What is validated, and what is not

Validated here, by running it:

* the three notebooks end to end in local PySpark 3.5.3 + Delta 3.2.0 on one
  generated month, which is where the numbers in [Results](#results) come from
* the 75 tests in `tests/`, against a local Spark session
* the Delta behaviour the design relies on: `replaceWhere` re-runs leave the row
  count unchanged, a day that stops producing rows is removed, `MERGE` behaves as
  SCD1, and the run log accepts the new columns on an older table

Not validated, because there is no Azure subscription behind this repository:

* the ADF pipeline has never been deployed to a data factory or run
* the managed identity role assignments (Storage Blob Data Contributor, Key Vault
  Secrets User) are instructions, not permissions anyone granted
* the Key Vault linked service and the Databricks secret scope are templates
* the notebooks have never run on a Databricks cluster: the local harness runs the
  same code, but the widget, cluster and Volumes behaviour is untested
* `scripts/download_tlc_data.py --upload-to` has not uploaded to a real ADLS
  account, and `azure_identity` is not installed here
* the pipeline has not been run on a real TLC month: every number in Results is
  from the generated sample, and the README says so where the numbers appear

## Results

Measured, not estimated. These numbers come from running the three notebooks in
this repo end to end, in local mode, on one generated month:

* environment: PySpark 3.5.3 with Delta Lake 3.2.0, `master=local[2]`, Java 11
* data: `python scripts/generate_sample_data.py --month 2024-01 --rows 50000`,
  so the trips are synthetic: 50,000 generated rows, 3% of them deliberately
  broken, plus duplicate copies appended. The taxi zone lookup is the real
  `taxi_zone_lookup.csv` from TLC.
* run: `01_bronze_ingest` -> `02_silver_transform` -> `03_gold_star_schema` with
  `source_month = 2024-01`

| Metric | 2024-01 (local run, generated data) |
| --- | --- |
| Bronze rows | 50,250 |
| Silver rows after quality rules | 48,750 |
| Rows rejected (kept in `dq.rejected_trips`) | 1,500 |
| Duplicate rows removed | 250 |
| Gold `fact_trips` rows | 48,750 |
| Distinct pickup zones in gold | 17 |
| `dim_zone` / `dim_date` rows | 266 / 32 |
| `dim_vendor` / `dim_payment_type` rows | 3 / 6 |
| `daily_zone_revenue` rows | 527 |
| Layer wall time (bronze / silver / gold) | 22.7s / 45.8s / 46.5s |

Rules that fired, as recorded in `dq.rule_counts`. `Rows in` is the row count
when the rule was applied, and the rules run in this order:

| Rule | Rows in | Dropped |
| --- | --- | --- |
| `pickup_not_null` | 50,250 | 250 |
| `dropoff_not_null` | 50,000 | 0 |
| `dropoff_after_pickup` | 50,000 | 250 |
| `duration_1_to_360_minutes` | 49,750 | 0 |
| `distance_over_0_under_200_miles` | 49,750 | 250 |
| `passengers_0_to_8` | 49,500 | 0 |
| `fare_not_negative` | 49,500 | 250 |
| `total_not_negative` | 49,250 | 0 |
| `pickup_zone_present` | 49,250 | 0 |
| `pickup_inside_source_month` | 49,250 | 250 |
| `duplicate_trip_removed` | 49,000 | 250 |

The rejected rows add up to the same 1,500, and the top pickup zone in the
month is Union Sq with 2,966 trips. `distinct pickup zones in gold` is 17 because
the generator draws from 17 zone ids, so 17 is a property of the sample, not of
the pipeline: a real file covers all 265 zones.

These are sample-run numbers. A real TLC month is a much bigger file (the
2024-01 parquet is 49.9 MB, about 3 million rows) and will produce different
figures; that run is the one worth quoting, and this table is where it goes.

### Reproduce these numbers on a laptop

No Azure and no Databricks account needed. Java 11 or newer, and the first run
takes a minute longer because it downloads the Delta Lake jars:

```bash
pip install -r requirements-dev.txt
python scripts/generate_sample_data.py --month 2024-01 --rows 50000 --out local_lake/landing
python scripts/download_tlc_data.py --zone-lookup-only --out local_lake/landing
python scripts/run_local.py --source-month 2024-01 --storage-root local_lake
```

`scripts/run_local.py` is a test harness, not part of the pipeline. It executes
the notebooks' own code in a local Spark session and stubs only the Databricks
parts: `dbutils.widgets` (fed from the command line), `display()`, and the `%md`
and `%run` directives. It then prints the counts shown above. `--summary-only`
re-prints those counts from an existing lake without re-running the notebooks.

## Monitoring and security

Every layer writes one structured JSON log line and one row in
`<root>/_meta/run_log` with its status, rows in, rows out, rows rejected,
duration and error message. `docs/monitoring.md` lists the four queries worth
alerting on (a failed layer, a month that did not load, a rule that suddenly
removes much more, a layer that got much slower).

No credential is in this repository, and `tests/test_no_secrets.py` fails the
build if one appears. ADLS access uses the ADF managed identity, the optional
Databricks token belongs in Key Vault (`adf/linkedService/ls_key_vault.json`),
and the upload script authenticates with your own identity instead of a SAS
token. `docs/security.md` has the detail, including what is not validated.

## What is built vs what is next

**Built**

* ADF ingestion: linked services, binary datasets, a fail-fast guard for an empty
  month list, and a pipeline that skips files that already landed and retries the
  copy. Reviewed in `docs/adf-review.md`, not deployed.
* Bronze, silver and gold notebooks, now thin wrappers over a tested package.
* A star schema with `MERGE`d dimensions, an unknown member, and one aggregate.
* Quality rules with a rejects table and per-rule counts.
* Structured logs and a run log with status, duration and error per layer.
* A pytest suite of 75 tests, run locally against Spark 3.5.3 + Delta 3.2.0.
* A real end-to-end run of all three notebooks on one generated month, with the
  measured output in [Results](#results).

**Next**

* Run it on one real TLC month (locally or on Azure) and add those numbers next
  to the sample run in Results.
* Deploy the ADF pipeline to a real subscription and replace the "unvalidated"
  notes with the actual run history.
* A Databricks Workflow (or ADF Notebook activities) that chains the three
  notebooks on a schedule instead of running them by hand.
* Screenshots of the ADF pipeline run and the Databricks job (real ones, from a
  real run).
* A dashboard on `daily_zone_revenue` (Databricks SQL or Power BI).

## Data source

NYC Taxi & Limousine Commission trip record data, published at
<https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page> and served from
`https://d37ci6vzurychx.cloudfront.net/trip-data/`. Column meanings and code
values come from the official
[data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf).

The trip data is public. This repository contains no TLC data: you download it.
