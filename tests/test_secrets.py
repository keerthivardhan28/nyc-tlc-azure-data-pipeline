"""Secret resolution: no code path returns a hardcoded credential."""

from __future__ import annotations

import pytest

from tlc_pipeline.errors import PipelineError
from tlc_pipeline.secrets import get_secret


class FakeDbutils:
    class secrets:  # noqa: N801 - mirrors the Databricks object
        @staticmethod
        def get(scope: str, key: str) -> str:
            if key == "missing":
                raise Exception("secret does not exist")
            return f"{scope}:{key}:value"


def test_environment_variable_wins_for_local_runs(monkeypatch):
    monkeypatch.setenv("TLC_TEST_SECRET", "from-env")
    assert get_secret("anything", env_var="TLC_TEST_SECRET") == "from-env"


def test_dbutils_secret_scope_is_used_inside_databricks():
    assert get_secret("token", scope="tlc", dbutils=FakeDbutils()) == "tlc:token:value"


def test_default_is_returned_when_the_scope_has_no_such_key():
    assert get_secret("missing", dbutils=FakeDbutils(), default="fallback") == "fallback"


def test_missing_scope_entry_raises_with_guidance():
    with pytest.raises(PipelineError) as error:
        get_secret("missing", dbutils=FakeDbutils())
    assert "Key Vault-backed secret scope" in str(error.value)


def test_no_source_at_all_raises_instead_of_inventing_a_value():
    with pytest.raises(PipelineError) as error:
        get_secret("token", env_var="TLC_TEST_SECRET_NOT_SET")
    assert "Never hardcode it" in str(error.value)
