# Azure Data Factory part

ADF does one job in this project: copy the monthly TLC parquet file into the lake,
untouched. Everything that transforms data lives in Databricks (see `notebooks/`).

`docs/adf-review.md` is the review of this pipeline: what was already right, what
changed, what is still missing and why, and the steps to verify it on a real
subscription. None of it has been deployed to Azure from this repository.

## Files

| File | What it is |
| --- | --- |
| `linkedService/ls_http_tlc.json` | The public TLC download host. No credentials needed. |
| `linkedService/ls_adls_gen2.json` | Your ADLS Gen2 account. **Needs your storage account name.** |
| `linkedService/ls_key_vault.json` | Key Vault for the optional Databricks token. **Needs your vault name.** |
| `dataset/ds_binary_tlc_source.json` | One monthly parquet file on the TLC host. |
| `dataset/ds_binary_bronze_sink.json` | The landing folder in ADLS Gen2. |
| `pipeline/pl_ingest_tlc_monthly.json` | The pipeline: fail fast if no month was given, then for each month check whether the file already landed and copy it if not. |

## Import into ADF Studio

Each file can be pasted straight into the resource's code view. Do the linked
services first, then the datasets, then the pipeline.

1. **Linked services**: ADF Studio -> Manage -> Linked services -> **New** ->
   choose any type -> in the editor click the **{}** (code) icon -> replace the
   body with `ls_http_tlc.json` -> OK. Repeat with `ls_adls_gen2.json`, and with
   `ls_key_vault.json` only if you are adding the Databricks steps.
2. **Datasets**: Author -> **+** -> Dataset -> pick any connector -> **{}** code
   view -> paste `ds_binary_tlc_source.json` -> OK. Repeat for the sink dataset.
3. **Pipeline**: Author -> **+** -> Pipeline -> **{}** code view -> paste
   `pl_ingest_tlc_monthly.json` -> OK -> **Publish all**.

## What you have to fill in

| Where | What |
| --- | --- |
| `ls_adls_gen2.json` | Replace `<storage-account>` in the URL with your ADLS Gen2 account name. |
| Storage permissions | Give the factory's **system-assigned managed identity** the **Storage Blob Data Contributor** role on the container (Storage -> container -> Access control (IAM) -> Add role assignment). Without it the copy fails at the sink with a 403. |
| `ls_key_vault.json` (optional) | Replace `<your-key-vault-name>`, then give the factory's managed identity the **Key Vault Secrets User** role on the vault. |
| Pipeline parameters | `monthsToIngest` (for example `["2024-01","2024-02"]`), `bronzeContainer` (default `landing`), `bronzeFolder` (default `yellow`). |

Nothing is scheduled. When you want it to run on a schedule, add a schedule
trigger in ADF Studio (Author -> Trigger -> New/Edit), start it in **Stopped**
state first, run it once manually, then start it. TLC publishes a month's file
partway through the following month, so a daily trigger that re-processes the
previous month is the safe cadence, and the pipeline is idempotent, so re-running
is cheap.

## What the pipeline does with its parameters

`monthsToIngest` must not be empty: `MonthsToIngestProvided` fails the run with
`MONTHS_TO_INGEST_EMPTY` rather than succeeding after copying nothing. For each
month the `GetMetadata` activity checks whether
`<container>/<folder>/<filePrefix><month>.parquet` already exists; the copy runs
only when it does not, or when `forceReload` is true.

## Why the copy is binary

`BinarySource` -> `BinarySink` copies the parquet file byte for byte. ADF never
parses the schema, so a month with an extra column (TLC added
`cbd_congestion_fee` in 2025) cannot break the ingestion. Databricks reads the
file with `mergeSchema` and handles the drift where it can be handled properly.

## Adding the Databricks steps to the same pipeline (optional)

If you want ADF to orchestrate the transforms too:

1. Create a linked service of type **Azure Databricks** with your workspace URL,
   an existing interactive cluster id, and authentication through a personal
   access token stored in **Azure Key Vault** (`ls_key_vault.json`). Do not paste
   a token into a linked service definition in a public repository.
2. Add three **Notebook** activities after `ForEachMonth`, one per notebook, each
   with the base parameters `run_date`, `source_month` and `storage_root`.

This is deliberately not included as JSON: the linked service needs your
workspace URL, cluster id and a Key Vault reference, and a template full of those
placeholders tends to fail on import rather than help.
