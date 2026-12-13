# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Shared setup
# MAGIC
# MAGIC Imported by the other notebooks with `%run ./00_common`.
# MAGIC
# MAGIC This file does two things: it makes the `tlc_pipeline` package importable,
# MAGIC and it turns notebook widgets into one `PipelineConfig`. The logic itself
# MAGIC lives in `src/tlc_pipeline/` so it can be unit tested without a cluster.
# MAGIC
# MAGIC **Where the package has to be.** The notebooks find it by walking up from
# MAGIC the working directory (or from this file) looking for `src/tlc_pipeline`.
# MAGIC In Databricks that means the repo must be a **Git folder** (Repos), where
# MAGIC the working directory is the repo root. If you imported the notebooks one
# MAGIC by one into the workspace instead, set the environment variable
# MAGIC `TLC_PIPELINE_SRC` to the absolute path of the `src` folder.

# COMMAND ----------

import os
import sys
from datetime import date


def _add_pipeline_src() -> str:
    """Put the repo's `src` folder on sys.path and return it."""
    candidates = []
    env = os.environ.get("TLC_PIPELINE_SRC")
    if env:
        candidates.append(env)
    try:
        candidates.append(os.path.dirname(os.path.abspath(__file__)))
    except NameError:
        pass
    candidates.append(os.getcwd())

    for start in candidates:
        current = os.path.abspath(start)
        for _ in range(6):
            src = os.path.join(current, "src")
            if os.path.isdir(os.path.join(src, "tlc_pipeline")):
                if src not in sys.path:
                    sys.path.insert(0, src)
                return src
            parent = os.path.dirname(current)
            if parent == current:
                break
            current = parent

    raise ImportError(
        "could not find the tlc_pipeline package. Put this repo in a Databricks Git folder "
        "(so the working directory is the repo root), or set TLC_PIPELINE_SRC to the "
        "absolute path of the repo's src folder."
    )


SRC_PATH = _add_pipeline_src()

from tlc_pipeline.config import PipelineConfig, month_for_run_date, paths, parse_month, run_id  # noqa: E402
from tlc_pipeline.observability import log_event  # noqa: E402
from tlc_pipeline.pipeline import run_bronze, run_gold, run_silver  # noqa: E402
from tlc_pipeline.quality import apply_rules, rules_for_month  # noqa: E402
from tlc_pipeline.schema import SILVER_COLUMNS, prepare_silver  # noqa: E402

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets
# MAGIC
# MAGIC `dbutils` only exists inside Databricks. Outside it (the local runner, a
# MAGIC test) the helpers fall back to defaults, which is why the same notebook
# MAGIC code runs in both places.


def text_widget(name: str, default: str, label: str) -> None:
    try:
        dbutils.widgets.text(name, default, label)  # noqa: F821
    except Exception:
        pass


def widget(name: str, default: str | None = None) -> str | None:
    try:
        value = dbutils.widgets.get(name)  # noqa: F821
        if value not in (None, ""):
            return value
    except Exception:
        pass
    return default


def require(name: str) -> str:
    value = widget(name)
    if value is None or str(value).strip() == "":
        raise ValueError(
            f"Parameter '{name}' is required. Set the notebook widget '{name}', "
            "for example /Volumes/workspace/tlc/landing or abfss://landing@<account>.dfs.core.windows.net"
        )
    return str(value).strip()


def pipeline_config() -> PipelineConfig:
    """Read the widgets and build the config every layer takes."""
    text_widget("run_date", "", "Run date, YYYY-MM-DD (default: today)")
    text_widget("source_month", "", "Source month, YYYY-MM (default: previous month of run_date)")
    text_widget("storage_root", "", "Lake root: abfss://... or /Volumes/... or /tmp/tlc")
    text_widget("landing_path", "", "Optional: folder holding the raw parquet (default: <storage_root>/landing)")
    text_widget("zone_lookup_path", "", "Optional: taxi_zone_lookup.csv (default: <storage_root>/landing/taxi_zone_lookup.csv)")

    run_date = widget("run_date") or date.today().isoformat()
    source_month = widget("source_month") or month_for_run_date(run_date)
    return PipelineConfig(
        storage_root=require("storage_root"),
        source_month=source_month,
        run_date=run_date,
        run=run_id(),
        landing_path=widget("landing_path") or "",
        zone_lookup_path=widget("zone_lookup_path") or "",
    )


print(f"tlc_pipeline imported from {SRC_PATH}")
