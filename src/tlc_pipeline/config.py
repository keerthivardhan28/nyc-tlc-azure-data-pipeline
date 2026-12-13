"""Parameters, month arithmetic and lake paths.

One module so the notebooks, the local runner and the tests all agree on what
``storage_root`` means and how a month is normalised.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

_MONTH_RE = re.compile(r"(\d{4})-(\d{1,2})")


def parse_month(value: str) -> str:
    """Validate a YYYY-MM string and return it normalised as YYYY-MM."""
    match = _MONTH_RE.fullmatch(str(value).strip())
    if not match:
        raise ValueError(f"Expected a month as YYYY-MM, got {value!r}")
    year, month = int(match.group(1)), int(match.group(2))
    if not 1 <= month <= 12:
        raise ValueError(f"Month out of range in {value!r}")
    return f"{year:04d}-{month:02d}"


def month_bounds(month: str) -> tuple[date, date]:
    """First day of ``month`` and first day of the following month."""
    year, mon = (int(part) for part in parse_month(month).split("-"))
    start = date(year, mon, 1)
    end = date(year + 1, 1, 1) if mon == 12 else date(year, mon + 1, 1)
    return start, end


def month_for_run_date(run_date: str) -> str:
    """The month a daily run should process: the previous calendar month.

    TLC publishes a month's file partway through the following month, so the
    daily job re-processes the most recently closed month and relies on the
    pipeline being idempotent.
    """
    day = datetime.strptime(str(run_date).strip(), "%Y-%m-%d").date()
    first_of_this_month = day.replace(day=1)
    if first_of_this_month.month == 1:
        return f"{first_of_this_month.year - 1}-12"
    return f"{first_of_this_month.year}-{first_of_this_month.month - 1:02d}"


def run_id(now: datetime | None = None) -> str:
    """A sortable UTC id for one run, used to tie log lines to table writes."""
    moment = now or datetime.now(timezone.utc)
    return moment.strftime("%Y%m%dT%H%M%SZ")


def paths(storage_root: str) -> dict[str, str]:
    """All layer paths under one lake root.

    ``storage_root`` is whatever your environment uses:
      * ADLS Gen2:  abfss://lake@<account>.dfs.core.windows.net/
      * UC volume:  /Volumes/<catalog>/<schema>/<volume>
      * local disk: /tmp/tlc   (handy for a quick local test)
    """
    root = str(storage_root).rstrip("/")
    if not root:
        raise ValueError("storage_root is required (for example /tmp/tlc or abfss://.../)")
    return {
        "landing": f"{root}/landing",
        "bronze": f"{root}/bronze",
        "silver": f"{root}/silver",
        "gold": f"{root}/gold",
        "dq": f"{root}/dq",
        "meta": f"{root}/_meta",
    }


@dataclass(frozen=True)
class PipelineConfig:
    """Everything one layer needs to run, resolved once and passed down."""

    storage_root: str
    source_month: str
    run_date: str = ""
    run: str = field(default="")
    landing_path: str = ""
    zone_lookup_path: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_month", parse_month(self.source_month))
        object.__setattr__(self, "storage_root", str(self.storage_root).rstrip("/"))
        if not self.storage_root:
            raise ValueError("storage_root is required (for example /tmp/tlc or abfss://.../)")
        if not self.run_date:
            object.__setattr__(self, "run_date", date.today().isoformat())
        if not self.run:
            object.__setattr__(self, "run", run_id())

    # -- paths ---------------------------------------------------------
    @property
    def lake(self) -> dict[str, str]:
        return paths(self.storage_root)

    @property
    def landing(self) -> str:
        return (self.landing_path or self.lake["landing"]).rstrip("/")

    @property
    def source_file(self) -> str:
        return f"{self.landing}/yellow_tripdata_{self.source_month}.parquet"

    @property
    def zone_lookup(self) -> str:
        return self.zone_lookup_path or f"{self.landing}/taxi_zone_lookup.csv"

    @property
    def bronze_table(self) -> str:
        return f"{self.lake['bronze']}/yellow_trips_raw"

    @property
    def silver_table(self) -> str:
        return f"{self.lake['silver']}/yellow_trips"

    @property
    def rejected_table(self) -> str:
        return f"{self.lake['dq']}/rejected_trips"

    @property
    def dq_counts_table(self) -> str:
        return f"{self.lake['dq']}/rule_counts"

    @property
    def gold_root(self) -> str:
        return self.lake["gold"]

    @property
    def run_log_table(self) -> str:
        return f"{self.lake['meta']}/run_log"

    @property
    def batch_id(self) -> str:
        """Identifies the unit of work: one month, one run."""
        return f"{self.source_month}-{self.run}"
