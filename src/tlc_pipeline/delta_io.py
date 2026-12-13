"""Delta Lake reads and writes, one helper per idempotency contract.

Every month-scoped write uses ``replaceWhere`` on the month column. That is a
stronger guarantee than dynamic partition overwrite: dynamic overwrite replaces
only the partitions *present in the batch*, so a day that stops producing rows
after a rule change keeps its old rows forever. ``replaceWhere`` replaces the
whole logical slice, including the partitions the new batch does not contain, and
Delta refuses the write if a row does not satisfy the predicate, so a filter bug
cannot quietly write the wrong month.

Verified locally on Delta Lake 3.2.0: two identical writes leave the same row
count, a write that drops a day removes that day's files, and an empty DataFrame
clears the month.
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame

from tlc_pipeline.errors import MissingSourceError, PipelineError
from tlc_pipeline.spark import set_partition_overwrite_mode


def path_exists(spark, path: str) -> bool:
    """True if ``path`` exists, for local paths and for URIs (abfss://, dbfs:/)."""
    if not path:
        return False
    if "://" not in path:
        return os.path.exists(path)
    try:
        jvm = spark._jvm  # noqa: SLF001 - the only way to reach the Hadoop FS from PySpark
        hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
        filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())  # noqa: SLF001
        return bool(filesystem.exists(hadoop_path))
    except Exception:  # noqa: BLE001 - treat an unreadable path as absent
        return False


def table_exists(spark, path: str) -> bool:
    """True if a Delta table (or any directory) exists at ``path``."""
    return path_exists(spark, path)


def read_delta(spark, path: str, *, hint: str = "") -> DataFrame:
    """Read a Delta table, with an error that says what to run instead of a stack trace."""
    if not table_exists(spark, path):
        raise MissingSourceError(f"no Delta table at {path}. {hint}".strip())
    try:
        return spark.read.format("delta").load(path)
    except Exception as error:  # noqa: BLE001 - re-raised with the path attached
        raise PipelineError(f"could not read the Delta table at {path}: {error}") from error


def write_month_replace(
    spark,
    df: DataFrame,
    path: str,
    month: str,
    *,
    column: str = "source_month",
    partition_by: str | None = None,
    merge_schema: bool = True,
) -> None:
    """Write one month of ``df`` to ``path``, replacing exactly that month.

    ``column`` must exist in ``df`` and every row must satisfy
    ``column = month``: Delta enforces that with an invariant check, so a filter
    mistake fails the write instead of corrupting the table.
    """
    set_partition_overwrite_mode(spark, "static")
    writer = df.write.format("delta").mode("overwrite").option("replaceWhere", f"{column} = '{month}'")
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(path)


def upsert(spark, df: DataFrame, path: str, key: str) -> None:
    """MERGE ``df`` into the Delta table at ``path`` on ``key`` (create it if missing).

    SCD1: a matching key is overwritten in place, so re-running a month never
    adds a second dimension member.
    """
    from delta.tables import DeltaTable

    if not table_exists(spark, path):
        df.write.format("delta").option("mergeSchema", "true").save(path)
        return

    (
        DeltaTable.forPath(spark, path)
        .alias("target")
        .merge(df.alias("source"), f"target.{key} = source.{key}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def register_table(spark, table_name: str, path: str) -> bool:
    """Register a path-based Delta table in the metastore.

    A missing schema or an unprivileged catalog is not fatal: the tables are
    path-based, so every query can use the path instead.
    """
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} USING DELTA LOCATION '{path}'")
        return True
    except Exception as error:  # noqa: BLE001 - registering is a convenience
        print(f"note: could not register {table_name} ({error}); query the path instead")
        return False
