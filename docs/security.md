# Security and secrets

The rule this repo follows: **no credential is ever in the repository, in a
notebook, or in a log line.** `tests/test_no_secrets.py` fails the build if a
GitHub token, AWS key, storage account key, connection string, SAS signature,
private key block or Databricks token appears in a tracked file.

## Where each secret lives

| Secret | Where it belongs | How the code gets it |
| --- | --- | --- |
| ADLS Gen2 access | nowhere: use the identity | ADF copy uses the factory's **system-assigned managed identity** with *Storage Blob Data Contributor* on the container. Databricks reads the lake through its own managed identity or an access connector, not a key. |
| Databricks personal access token (only if you add ADF Notebook activities) | Azure Key Vault | ADF linked service references the vault secret; the vault access is granted to the factory's managed identity (*Key Vault Secrets User*). See `adf/linkedService/ls_key_vault.json`. |
| Anything a notebook needs at runtime | Databricks secret scope, ideally Key Vault-backed | `tlc_pipeline.secrets.get_secret("name", scope="tlc")` |
| Uploading files from a laptop | your own `az login` / managed identity | `tlc_pipeline.secrets.azure_credential()` returns `DefaultAzureCredential`, which prefers a managed identity and falls back to the developer's login. No key, no connection string. |

`get_secret` resolves in this order: an explicit `dbutils` object, then an
environment variable (local development only), then a caller-supplied default.
If none applies it raises with instructions. There is no fallback that reads a
file from the repo.

## Uploading to ADLS from a laptop

```bash
az login                                   # or run on a machine with a managed identity
python scripts/download_tlc_data.py --month 2024-01 \
  --upload-to abfss://landing@<account>.dfs.core.windows.net/yellow
```

The upload uses `DefaultAzureCredential` and the Azure Storage SDK, so the
identity needs *Storage Blob Data Contributor* on the container. Nothing is
pasted into a shell history.

## What is not validated here

There is no Azure subscription behind this repository. The managed identity
grants, the Key Vault linked service, and the ADF deployment are documented and
templated, but **they have not been deployed or exercised on Azure**. The
Databricks side has been run locally in PySpark + Delta only. Treat the Azure
configuration as reviewed-but-unproven, and expect to adjust role assignment
names if your tenant uses custom roles.

## Things deliberately not done

* No service principal secret in the repo, in a dataset, or in a linked service
  definition. If you need one, it goes in Key Vault and is referenced, never
  pasted.
* No `spark.conf` line that sets a key. Cluster-level Spark configs belong to the
  cluster policy, not to a notebook.
* No screenshot or log line that prints a token, a storage key or a full
  connection string. The structured logs in `observability.py` log counts, ids
  and paths only.
