"""Data quality rules: one pass, one reason per rejected row, counts per rule.

Two things this module is deliberate about.

**Rules name silver columns, never source columns.** The previous version wrote
its rules as SQL strings against the *bronze* names (``tpep_pickup_datetime``)
while filtering the *typed* frame. That only resolves because Spark still finds
the pre-alias attributes under a plain projection; the moment the frame is
materialised (cached, written and re-read, or built directly in a test) the rule
fails with an unresolved column. The rules here use ``pickup_ts``/``dropoff_ts``
and :func:`schema.prepare_silver` asserts the column set before they run.

**A rule passes only when its condition is TRUE.** ``IS NOT TRUE`` treats a null
as a failure, which is what the old ``df.filter(condition)`` did implicitly.
Nulls are therefore rejected with a reason instead of vanishing.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from tlc_pipeline.config import month_bounds
from tlc_pipeline.schema import CRITICAL_COLUMNS, SILVER_COLUMNS

REJECT_RULE_COLUMN = "_reject_rule"
REJECT_REASON_COLUMN = "_reject_reason"

#: There is no official trip id in TLC data, so duplicates are defined on the
#: columns that describe the trip itself. Two genuine trips identical on all of
#: these are indistinguishable in this dataset: a documented approximation.
NATURAL_KEY: tuple[str, ...] = (
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pickup_zone_id",
    "dropoff_zone_id",
    "total_amount",
)

#: Order used to pick which of several duplicate rows survives, so a re-run
#: keeps the same row instead of a random one.
DEDUPE_ORDER: tuple[str, ...] = ("pickup_ts", "dropoff_ts", "total_amount", "trip_distance_mi", "fare_amount")


@dataclass(frozen=True)
class Rule:
    name: str
    condition: str
    reason: str


#: Rules applied in this order. Thresholds are deliberately loose: they remove
#: records that cannot be a metered NYC taxi trip, not records that are merely
#: unusual.
DQ_RULES: tuple[Rule, ...] = (
    Rule("pickup_not_null", "pickup_ts IS NOT NULL", "pickup timestamp is null"),
    Rule("dropoff_not_null", "dropoff_ts IS NOT NULL", "dropoff timestamp is null"),
    Rule("dropoff_after_pickup", "dropoff_ts > pickup_ts", "dropoff is not after pickup"),
    Rule(
        "duration_1_to_360_minutes",
        "trip_duration_min BETWEEN 1 AND 360",
        "trip duration outside 1-360 minutes",
    ),
    Rule(
        "distance_over_0_under_200_miles",
        "trip_distance_mi > 0 AND trip_distance_mi <= 200",
        "trip distance outside (0, 200] miles",
    ),
    Rule(
        "passengers_0_to_8",
        "passenger_count IS NULL OR passenger_count BETWEEN 0 AND 8",
        "passenger count outside 0-8",
    ),
    Rule("fare_not_negative", "fare_amount >= 0", "fare amount is negative or null"),
    Rule("total_not_negative", "total_amount >= 0", "total amount is negative or null"),
    Rule("pickup_zone_present", "pickup_zone_id IS NOT NULL", "pickup zone id is null"),
)

DUPLICATE_RULE = Rule(
    "duplicate_trip_removed",
    "row_number() over the natural key = 1",
    "duplicate trip: same natural key as an earlier row",
)


def rules_for_month(month: str) -> tuple[Rule, ...]:
    """The static rules plus the month-boundary rule for ``month``."""
    start, end = month_bounds(month)
    return DQ_RULES + (
        Rule(
            "pickup_inside_source_month",
            f"pickup_date >= DATE'{start}' AND pickup_date < DATE'{end}'",
            f"pickup date outside {month}",
        ),
    )


@dataclass(frozen=True)
class RuleCount:
    rule: str
    rows_before: int
    rows_dropped: int


@dataclass
class QualityResult:
    valid: DataFrame
    rejected: DataFrame
    counts: list[RuleCount]
    rows_in: int
    rows_out: int
    rows_rejected: int
    duplicates_removed: int
    null_metrics: dict[str, int] = field(default_factory=dict)

    @property
    def counts_by_rule(self) -> dict[str, int]:
        return {count.rule: count.rows_dropped for count in self.counts}


def _flag_columns(rules) -> tuple[Column, Column]:
    """One column with the first failing rule name, one with its reason."""
    rule_column: Column | None = None
    reason_column: Column | None = None
    for rule in rules:
        failing = F.expr(f"({rule.condition}) IS NOT TRUE")
        rule_column = F.when(failing, F.lit(rule.name)) if rule_column is None else rule_column.when(failing, F.lit(rule.name))
        reason_column = F.when(failing, F.lit(rule.reason)) if reason_column is None else reason_column.when(failing, F.lit(rule.reason))
    assert rule_column is not None and reason_column is not None, "rules_for_month() must not be empty"
    return rule_column, reason_column


def deduplicate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split ``df`` into first-occurrence rows and duplicate rows."""
    order = [F.col(column).asc_nulls_last() for column in DEDUPE_ORDER]
    window = Window.partitionBy(*NATURAL_KEY).orderBy(*order)
    ranked = df.withColumn("_duplicate_rank", F.row_number().over(window))
    unique = ranked.filter(F.col("_duplicate_rank") == 1).drop("_duplicate_rank")
    duplicates = ranked.filter(F.col("_duplicate_rank") > 1).drop("_duplicate_rank")
    return unique, duplicates


def apply_rules(df: DataFrame, month: str) -> QualityResult:
    """Flag every row with its first failing rule, split it out, deduplicate.

    One aggregation pass produces both the per-rule counts and the null metrics,
    instead of the twenty full scans the old loop did (two counts per rule).
    """
    rules = rules_for_month(month)
    rule_column, reason_column = _flag_columns(rules)
    flagged = df.withColumn(REJECT_RULE_COLUMN, rule_column).withColumn(REJECT_REASON_COLUMN, reason_column)

    aggregates = [F.count(F.lit(1)).alias("rows_in")]
    aggregates += [
        F.sum(F.when(F.col(REJECT_RULE_COLUMN) == rule.name, 1).otherwise(0)).alias(f"rule__{rule.name}")
        for rule in rules
    ]
    aggregates += [
        F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(f"null__{column}")
        for column in CRITICAL_COLUMNS
    ]
    metrics = flagged.agg(*aggregates).first().asDict()
    rows_in = int(metrics["rows_in"])

    counts: list[RuleCount] = []
    dropped_so_far = 0
    for rule in rules:
        dropped = int(metrics[f"rule__{rule.name}"])
        counts.append(RuleCount(rule.name, rows_in - dropped_so_far, dropped))
        dropped_so_far += dropped

    valid = flagged.filter(F.col(REJECT_RULE_COLUMN).isNull()).drop(REJECT_RULE_COLUMN, REJECT_REASON_COLUMN)
    rejected = flagged.filter(F.col(REJECT_RULE_COLUMN).isNotNull())

    valid, duplicates = deduplicate(valid)
    duplicates_removed = duplicates.count()
    # Always add the reason columns, even with zero duplicates: the union below
    # needs both sides to have the same columns.
    duplicates = duplicates.withColumn(REJECT_RULE_COLUMN, F.lit(DUPLICATE_RULE.name)).withColumn(
        REJECT_REASON_COLUMN, F.lit(DUPLICATE_RULE.reason)
    )
    counts.append(RuleCount(DUPLICATE_RULE.name, rows_in - dropped_so_far, duplicates_removed))
    dropped_so_far += duplicates_removed

    rejected = rejected.unionByName(duplicates)
    rows_out = rows_in - dropped_so_far
    null_metrics = {column: int(metrics[f"null__{column}"]) for column in CRITICAL_COLUMNS}

    return QualityResult(
        valid=valid,
        rejected=rejected,
        counts=counts,
        rows_in=rows_in,
        rows_out=rows_out,
        rows_rejected=dropped_so_far,
        duplicates_removed=duplicates_removed,
        null_metrics=null_metrics,
    )


def counts_frame(spark, result: QualityResult, month: str, run: str) -> DataFrame:
    """The ``dq.rule_counts`` rows for one run."""
    from tlc_pipeline.observability import utcnow

    schema = "rule string, rows_before long, rows_dropped long, source_month string, run_id string, logged_at timestamp"
    rows = [
        (count.rule, int(count.rows_before), int(count.rows_dropped), month, run, utcnow())
        for count in result.counts
    ]
    return spark.createDataFrame(rows, schema)


def rejected_columns() -> tuple[str, ...]:
    """Columns of the rejects table: the silver contract plus the reason."""
    return SILVER_COLUMNS + (REJECT_RULE_COLUMN, REJECT_REASON_COLUMN)
