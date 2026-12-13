"""A repository-level guard: no credentials, keys or SAS tokens in tracked files."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SKIP_DIRS = {".git", "local_lake", "data", "__pycache__", ".pytest_cache", ".venv", "venv"}
#: This file holds the patterns themselves, so it would always match.
SKIP_FILES = {"tests/test_no_secrets.py"}

#: Patterns that mean a real credential is in the file, not a placeholder.
SECRET_PATTERNS = {
    "github token": re.compile(r"gh[pousr]_[A-Za-z0-9]{20,}"),
    "aws access key": re.compile(r"AKIA[0-9A-Z]{16}"),
    "storage account key": re.compile(r"AccountKey=[A-Za-z0-9+/=]{20,}"),
    "storage connection string": re.compile(r"DefaultEndpointsProtocol=https;AccountName="),
    "sas token": re.compile(r"[?&]sig=[A-Za-z0-9%+/=]{20,}"),
    "private key block": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "databricks token": re.compile(r"dapi[0-9a-f]{32}"),
}


def repository_files():
    for path in REPO_ROOT.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(REPO_ROOT)
        if SKIP_DIRS & set(relative.parts) or str(relative) in SKIP_FILES:
            continue
        yield path


@pytest.mark.parametrize("label,pattern", SECRET_PATTERNS.items())
def test_no_credentials_are_committed(label, pattern):
    offenders = []
    for path in repository_files():
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:  # pragma: no cover - unreadable file
            continue
        if pattern.search(text):
            offenders.append(str(path.relative_to(REPO_ROOT)))
    assert not offenders, f"{label} found in {offenders}"


def test_gitignore_keeps_local_data_out_of_the_repo():
    ignored = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    for entry in ("data/", "local_lake/", ".env", "*.parquet"):
        assert entry in ignored
