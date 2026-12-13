"""Credential handling: nothing secret ever lives in this repository.

Order of resolution for a secret:

1. an explicit ``dbutils`` object (a Databricks secret scope, normally a
   Key Vault-backed scope),
2. an environment variable, for local development only,
3. a default value, if the caller has one.

There is no fourth option that reads a secret from a file in the repo, and no
function here ever logs or returns a secret to the log.
"""

from __future__ import annotations

import os
from typing import Any

from tlc_pipeline.errors import PipelineError

_MISSING = object()


def get_secret(
    key: str,
    *,
    scope: str = "tlc",
    dbutils: Any | None = None,
    env_var: str | None = None,
    default: Any = _MISSING,
) -> str:
    """Return one secret, or raise :class:`PipelineError` explaining where to set it."""
    if env_var and os.environ.get(env_var):
        return os.environ[env_var]

    if dbutils is not None:
        try:
            return dbutils.secrets.get(scope=scope, key=key)
        except Exception as error:  # noqa: BLE001 - the message matters more than the type
            if default is not _MISSING:
                return default
            raise PipelineError(
                f"could not read secret '{key}' from Databricks secret scope '{scope}': {error}. "
                "Create a Key Vault-backed secret scope and grant this workspace read access to the vault."
            ) from error

    if default is not _MISSING:
        return default
    raise PipelineError(
        f"secret '{key}' is not available: pass a dbutils object, set the environment variable "
        f"'{env_var or key}', or give the caller a default. Never hardcode it."
    )


def azure_credential():
    """A managed-identity-first credential for the Azure SDK.

    On a Databricks cluster with a managed identity, or on a VM/ACI with one,
    this needs no secret at all: ``DefaultAzureCredential`` picks up the
    instance identity. Locally it falls back to the developer's ``az login``.
    """
    try:
        from azure.identity import DefaultAzureCredential
    except ImportError as error:  # pragma: no cover - optional dependency
        raise PipelineError(
            "azure-identity is not installed. Install it with "
            "`pip install azure-identity azure-storage-blob` to upload to ADLS Gen2."
        ) from error
    return DefaultAzureCredential(exclude_interactive_browser_credential=True)
