# NYC TLC Trip Data - Azure Medallion Pipeline

An end-to-end batch pipeline over the public NYC taxi trip records: **Azure Data
Factory** lands the monthly parquet files in **ADLS Gen2**, **Databricks** and
**PySpark** clean and conform them through **bronze, silver and gold Delta
tables**, and the gold layer is a small star schema (`fact_trips` plus four
dimensions) that a BI tool can query directly.

The data is the NYC Taxi & Limousine Commission's yellow taxi trip records, the
same public dataset used in most data engineering courses, but here it is treated
like a production feed: schema drift, dirty rows, re-runs that must not duplicate
data, and a data quality table that shows what each rule removed.

> **Status:** the code, notebooks and ADF templates are complete, and the three
> notebooks have been run end to end in local PySpark + Delta on a generated
> sample month. They have **not** been run on Azure. [Results](#results) reports
> that local run on synthetic trips, labelled as such, not a cloud run.
> Everything listed under [What is built](#what-is-built-vs-what-is-next) exists
> in the repo; everything under "what is next" does not exist yet.

## Architecture

```mermaid
flowchart TD
    A["TLC parquet, one file per month"] -->|"ADF binary copy"| B["ADLS Gen2 landing"]
    B -->|"01_bronze_ingest"| C["bronze.yellow_trips_raw"]
    C -->|"02_silver_transform"| D["silver.yellow_trips"]
    D -->|"03_gold_star_schema"| E["gold"]
    E --> F["fact_trips"]
    E --> G["dim_date, dim_zone,<br/>dim_vendor, dim_payment_type"]
    E --> H["daily_zone_revenue"]
```

In words: the TLC publishes one parquet file per month. ADF copies it into the
lake without parsing it. Databricks then reads that file once for bronze, and
each later layer reads only the layer before it, so a failure in silver never
means re-downloading anything.

## Layers

| Layer | Table | What it holds | Written how |
| --- | --- | --- | --- |
| Landing | - | The raw parquet file, byte for byte as TLC published it | ADF binary copy |
| Bronze | `bronze.yellow_trips_raw` | Every source row, original column names, plus `source_month`, `_source_file`, `_ingested_at`, `_run_id` | Delta, `replaceWhere source_month` |
| Silver | `silver.yellow_trips` | Typed, renamed, cleaned, deduplicated, with derived measures | Delta, dynamic partition overwrite on `pickup_date` |
| Gold | `gold.fact_trips`, `gold.dim_*`, `gold.daily_zone_revenue` | Star schema and one aggregate | Delta, dimensions `MERGE`d, facts overwritten per partition |
| Quality | `dq.rule_counts` | Rows kept and dropped per rule per month | Delta, `replaceWhere source_month` |
| Ops | `_meta/run_log` | One row per notebook run: rows in, rows out, run id | Delta append |

## Repository layout

```
notebooks/
  00_common.py            shared helpers (%run ./00_common)
  01_bronze_ingest.py     raw file -> bronze Delta table
  02_silver_transform.py  clean, conform, derive, dedupe -> silver
  03_gold_star_schema.py  star schema + daily zone aggregate
adf/
  linkedService/          HTTP source, ADLS Gen2 sink
  dataset/                binary source and sink datasets
  pipeline/pl_ingest_tlc_monthly.json
  README.md               how to import, and what you must fill in
scripts/
  download_tlc_data.py    download real monthly files (+ zone lookup)
  generate_sample_data.py synthetic month in the same schema, with dirty rows
  run_local.py            run the three notebooks on a laptop, print the counts
docs/architecture.md      layer contracts, partitioning, re-run behaviour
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
`storage_root = abfss://landing@<account>.dfs.core.windows.net` and
`landing_path = abfss://landing@<account>.dfs.core.windows.net/landing/yellow`.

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
give: `MERGE` for the dimensions, partition-level overwrite for idempotent
re-runs, and schema evolution when TLC adds a column. Delta also gives time
travel, so a bad silver write can be inspected before it is fixed.

**How a failed run is re-run without duplicates.** The unit of work is one month,
and every write is partition-scoped:

* Bronze uses `replaceWhere source_month = '2024-01'`, which replaces exactly
  that partition and leaves every other month alone.
* Silver and gold run with `spark.sql.sources.partitionOverwriteMode=dynamic`, so
  an overwrite touches only the `pickup_date` partitions present in the batch.
* The ADF pipeline checks whether the file already landed and skips the copy
  unless `forceReload` is true, so a retried pipeline does not re-download.

The result: run the same month twice and you get the same table, not double the
rows. Nothing in this pipeline appends blindly.

**Why partition by `pickup_date` in silver and gold, but by `source_month` in
bronze.** Bronze is an ingestion log, so its natural unit is the file. Silver and
gold are queried by date, so they are partitioned by date. `docs/architecture.md`
covers the trade-off (small files as the month count grows) and what to change
when that starts to bite.

**Schema drift is expected, not an error.** TLC added `airport_fee` in 2021 and
`cbd_congestion_fee` in 2025. Bronze is read and written with `mergeSchema`, and
silver reads the optional columns defensively (`optional("airport_fee")` returns
a typed null when the column is missing), so a 2019 file and a 2025 file can flow
through the same code.

**The unknown member.** Every dimension has a `-1` row ("Unknown"). A trip with a
null zone or an unmapped payment code still joins, so fact row counts never
change because of a join. Silent row loss in a star schema is very hard to notice
later.

**Quality rules are counted, not just applied.** `dq.rule_counts` records how many
rows each rule removed per month. A rule that suddenly removes 30% of a month is
a source problem, and this table is where you would see it.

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
| Rows removed by quality rules | 1,500 |
| Duplicate rows removed | 250 |
| Gold `fact_trips` rows | 48,750 |
| Distinct pickup zones in gold | 17 |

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

Dimension and aggregate output from the same run: `dim_zone` 266 rows (the 265
real TLC zones plus the unknown member), `dim_date` 32 rows (31 days plus the
unknown member), `dim_vendor` 3, `dim_payment_type` 6, `daily_zone_revenue` 527
date x zone rows, and `_meta/run_log` 3 rows, one per layer.

`distinct pickup zones in gold` is 17 because the generator draws from 17 zone
ids, so 17 is a property of the sample, not of the pipeline: a real file covers
all 265 zones.

These are sample-run numbers. A real TLC month is a much bigger file (the
2024-01 parquet is 49.9 MB) and will produce different figures; that run is the
one worth quoting, and this table is where it goes.

### Reproduce these numbers on a laptop

No Azure and no Databricks account needed. Java 11 or newer, and the first run
takes a minute longer because it downloads the Delta Lake jars:

```bash
pip install "pyspark==3.5.3" "delta-spark==3.2.0"
python scripts/generate_sample_data.py --month 2024-01 --rows 50000 --out local_lake/landing
python scripts/download_tlc_data.py --zone-lookup-only --out local_lake/landing
python scripts/run_local.py --source-month 2024-01 --storage-root local_lake
```

`scripts/run_local.py` is a test harness, not part of the pipeline. It executes
the notebooks' own code in a local Spark session and stubs only the Databricks
parts: `dbutils.widgets` (fed from the command line), `display()`, and the `%md`
and `%run` directives. It then prints the counts shown above. `--summary-only`
re-prints those counts from an existing lake without re-running the notebooks.

## What is built vs what is next

**Built**

* ADF ingestion: linked services, binary datasets, and a pipeline that skips
  files that already landed and retries the copy.
* Bronze, silver and gold notebooks with parameterised run date and month.
* A star schema with `MERGE`d dimensions, an unknown member, and one aggregate.
* Data quality rules that are counted into a table instead of silently filtering.
* A run log, a download script, a synthetic data generator, and this README.
* A real end-to-end run of all three notebooks on one generated month, with the
  measured output in [Results](#results).

**Next**

* Run it on one real TLC month (locally or on Azure) and add those numbers
  next to the sample run in Results.
* Screenshots of the ADF pipeline run and the Databricks job (real ones, from a
  real run).
* A Databricks Workflow (or ADF Notebook activities) that chains the three
  notebooks on a schedule instead of running them by hand.
* Tests: a small pytest suite over the transformation functions once they are
  extracted from the notebooks.
* A dashboard on `daily_zone_revenue` (Databricks SQL or Power BI).

## Data source

NYC Taxi & Limousine Commission trip record data, published at
<https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page> and served from
`https://d37ci6vzurychx.cloudfront.net/trip-data/`. Column meanings and code
values come from the official
[data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf).

The trip data is public. This repository contains no TLC data: you download it.
