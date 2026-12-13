"""Spark session helpers.

The same module builds the session for the local runner, the tests and (in
principle) any non-Databricks environment. On Databricks the cluster provides
the session, so the notebooks never call this.
"""

from __future__ import annotations

PARTITION_OVERWRITE_CONF = "spark.sql.sources.partitionOverwriteMode"
VALID_OVERWRITE_MODES = ("static", "dynamic")


def delta_builder(spark_builder):
    """Add the Delta Lake extension and catalog to a SparkSession.Builder."""
    return (
        spark_builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )


def local_spark_session(
    app_name: str = "tlc-local",
    master: str = "local[2]",
    shuffle_partitions: int = 4,
    driver_memory: str = "2g",
):
    """A local Spark session with Delta configured.

    Needs ``pyspark``, ``delta-spark`` and a Java runtime. The first call
    downloads the Delta jars from Maven, so it is slower than the ones after it.
    """
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.memory", driver_memory)
        .config("spark.ui.enabled", "false")
    )
    return configure_spark_with_delta_pip(delta_builder(builder)).getOrCreate()


def set_partition_overwrite_mode(spark, mode: str) -> None:
    """Set the session-wide partition overwrite mode, loudly.

    Two writes in this pipeline depend on this setting in opposite directions:
    ``replaceWhere`` needs ``static`` and the per-partition silver/gold writes
    need ``dynamic``. Leaving it to whatever the previous cell set is how a
    re-run silently wipes another month, so every write sets it explicitly.
    """
    if mode not in VALID_OVERWRITE_MODES:
        raise ValueError(f"partition overwrite mode must be one of {VALID_OVERWRITE_MODES}, got {mode!r}")
    spark.conf.set(PARTITION_OVERWRITE_CONF, mode)
