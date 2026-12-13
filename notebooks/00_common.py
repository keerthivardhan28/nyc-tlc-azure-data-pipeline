# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Shared helpers
# MAGIC
# MAGIC Imported by the other notebooks with `%run ./00_common`.
# MAGIC
# MAGIC Everything here works on Databricks **and** in a plain Spark session, so the
# MAGIC notebooks can be tested outside Databricks: widgets fall back to defaults when
# MAGIC `dbutils` is not available.

# COMMAND ----------

import re
from datetime import date, datetime


def text_widget(name: str, default: str, label: str) -> None:
    """Create a Databricks text widget if dbutils exists, otherwise do nothing."""
    try:
        dbutils.widgets.text(name, default, label)  # noqa: F821
    except Exception:
        pass


def widget(name: str, default: str | None = None) -> str | None:
    """Read a widget value, falling back to ``default`` outside Databricks."""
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
            "or run scripts/download_tlc_data.py and pass a local path."
        )
    return str(value).strip()


def paths(storage_root: str) -> dict[str, str]:
    """All layer paths under one lake root.

    ``storage_root`` is whatever your environment uses:
      * ADLS Gen2:  abfss://lake@<account>.dfs.core.windows.net/
      * UC volume:  /Volumes/<catalog>/<schema>/<volume>
      * local disk: /tmp/tlc   (handy for a quick local test)
    """
    root = storage_root.rstrip("/")
    return {
        "landing": f"{root}/landing",
        "bronze": f"{root}/bronze",
        "silver": f"{root}/silver",
        "gold": f"{root}/gold",
        "dq": f"{root}/dq",
        "meta": f"{root}/_meta",
    }


def parse_month(value: str) -> str:
    """Validate a YYYY-MM string and return it normalised."""
    match = re.fullmatch(r"(\d{4})-(\d{1,2})", str(value).strip())
    if not match:
        raise ValueError(f"Expected a month as YYYY-MM, got {value!r}")
    year, month = int(match.group(1)), int(match.group(2))
    if not 1 <= month <= 12:
        raise ValueError(f"Month out of range in {value!r}")
    return f"{year:04d}-{month:02d}"


def month_bounds(month: str) -> tuple[date, date]:
    """First day of the month and first day of the next month."""
    year, mon = (int(part) for part in month.split("-"))
    start = date(year, mon, 1)
    end = date(year + 1, 1, 1) if mon == 12 else date(year, mon + 1, 1)
    return start, end


def month_for_run_date(run_date: str) -> str:
    """The month a daily run should process: the previous calendar month.

    TLC publishes a month's file partway through the following month, so the
    daily job re-processes the most recently closed month and is idempotent.
    """
    day = datetime.strptime(run_date, "%Y-%m-%d").date()
    first_of_this_month = day.replace(day=1)
    if first_of_this_month.month == 1:
        return f"{first_of_this_month.year - 1}-12"
    return f"{first_of_this_month.year}-{first_of_this_month.month - 1:02d}"


def run_id() -> str:
    return datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")


def log_run(spark, meta_path: str, *, layer: str, source_month: str, rows_in: int, rows_out: int, run: str, notes: str = "") -> None:
    """Append one audit row per notebook run to <root>/_meta/run_log."""
    schema = (
        "logged_at timestamp, layer string, source_month string, "
        "rows_in long, rows_out long, run_id string, notes string"
    )
    row = [(datetime.utcnow(), layer, source_month, int(rows_in), int(rows_out), run, notes)]
    (
        spark.createDataFrame(row, schema)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(f"{meta_path.rstrip('/')}/run_log")
    )


def upsert(spark, df, path: str, key: str) -> None:
    """MERGE ``df`` into the Delta table at ``path`` on ``key`` (create it if missing)."""
    from delta.tables import DeltaTable

    if DeltaTable.isDeltaTable(spark, path):
        (
            DeltaTable.forPath(spark, path)
            .alias("target")
            .merge(df.alias("source"), f"target.{key} = source.{key}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df.write.format("delta").save(path)


def register_table(spark, table_name: str, path: str) -> None:
    """Register a path-based Delta table in the metastore, ignoring catalog errors."""
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} USING DELTA LOCATION '{path}'")
    except Exception as error:  # noqa: BLE001 - a missing schema is not fatal
        print(f"note: could not register {table_name} ({error}); query the path instead")
