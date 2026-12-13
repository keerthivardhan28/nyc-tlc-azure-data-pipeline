# ADF pipeline review

Reviewed `adf/pipeline/pl_ingest_tlc_monthly.json`, both datasets and both
linked services. This is what changed, what was already right, and what is
still unproven.

**Unproven is the important word:** there is no Azure subscription behind this
repository, so none of this has been deployed to a data factory or run. The JSON
is valid and the structure is the documented ADF shape; treat it as reviewed
configuration, not as a tested deployment.

## What was already right

* `BinarySource` -> `BinarySink`: the copy never parses parquet, so a month with
  an extra column cannot break ingestion. This is the right call for a landing
  layer.
* The landed-file check (`GetMetadata` on `exists`) plus `forceReload` makes a
  retried pipeline idempotent at the landing layer, which is what lets the
  Databricks layers assume "the file is complete or absent".
* `ForEach` is `isSequential: true`, so two months never race on the shared
  dimension `MERGE` or the run log append.
* Retries exist where they matter: the copy retries twice at 60s, `GetMetadata`
  retries once at 30s.
* The copy has a 1h timeout and a 15 min source request timeout, which is
  generous for a 50 MB file without being unbounded.

## What changed

1. **Removed a dead activity.** `LogRunStart` set a pipeline variable
   (`runStartedAt`) that nothing ever read. A run's start time is already in the
   factory's own monitor history, so the variable was noise that looked like
   auditing. Both the activity and the variable are gone.
2. **Added a fail-fast guard.** An empty `monthsToIngest` used to make the
   pipeline succeed while copying nothing, which reads as "the month is loaded".
   `MonthsToIngestProvided` now checks
   `greater(length(pipeline().parameters.monthsToIngest), 0)` and fails with
   `MONTHS_TO_INGEST_EMPTY` and a message that shows the expected shape.
3. **Added a Key Vault linked service template** (`linkedService/ls_key_vault.json`)
   for the optional Databricks Notebook activities, so a personal access token
   has somewhere to live that is not a linked service definition in a public
   repository.

## What is still missing, and why it is not in the JSON

* **No failure notification.** An activity that posts to Teams/Slack/email needs
  a real endpoint; a template with a placeholder URL fails on import and teaches
  nothing. Use an Azure Monitor alert rule on "Failed pipeline runs" for the
  factory instead.
* **No schedule trigger.** TLC publishes a month's file partway through the
  following month. The safe cadence is a daily trigger that re-processes the
  previous month, and the pipeline is idempotent, so a daily run is cheap. Add it
  in ADF Studio (Author -> Trigger), start it stopped, run once by hand, then
  start it. A trigger definition in the repo would be a placeholder that cannot
  be validated here.
* **No Databricks Notebook activities.** They need your workspace URL, a cluster
  id and a Key Vault-backed token, which is exactly the set of values that cannot
  be committed. `adf/README.md` describes the three activities and their
  parameters.
* **No month-format validation.** ADF has no regex function; a malformed entry
  surfaces as a 404 from the TLC host after two retries. The `Fail` guard covers
  the empty-list case, which is the one that silently succeeded.

## How to verify it on a real subscription

1. Import the linked services, then the datasets, then the pipeline.
2. Grant the factory's managed identity *Storage Blob Data Contributor* on the
   landing container.
3. Run with `monthsToIngest = ["2024-01"]` and watch the copy activity.
4. Run again with the same month: the copy should be skipped, not re-executed.
5. Run with `monthsToIngest = []`: the pipeline should fail with
   `MONTHS_TO_INGEST_EMPTY`.
6. Run with `forceReload = true`: the copy should execute again.
