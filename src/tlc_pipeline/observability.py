"""Structured logs and the run log table.

Every layer emits one JSON line per event (stdout, which Databricks and the
local runner both capture) and one row in ``<root>/_meta/run_log`` per run,
success or failure. The run log is the table you alert on and the place to look
when someone asks "did January load, and when".
"""

from __future__ import annotations

import json
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone

RUN_LOG_SCHEMA = (
    "logged_at timestamp, layer string, status string, source_month string, batch_id string, "
    "run_id string, rows_in long, rows_out long, rows_rejected long, duration_seconds double, "
    "started_at timestamp, finished_at timestamp, error string, notes string"
)

STATUS_SUCCEEDED = "SUCCEEDED"
STATUS_FAILED = "FAILED"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def log_event(event: str, *, level: str = "info", **fields) -> dict:
    """Write one structured log line and return the record it wrote."""
    record = {"ts": utcnow().isoformat(), "level": level, "event": event}
    record.update({key: value for key, value in fields.items() if value is not None})
    print(json.dumps(record, default=str, sort_keys=True), file=sys.stdout, flush=True)
    return record


class Timer:
    """Context manager that records how long a layer took."""

    def __init__(self) -> None:
        self.started_at = utcnow()
        self.duration_seconds = 0.0

    def __enter__(self) -> "Timer":
        self._start = time.perf_counter()
        return self

    def __exit__(self, *exc_info) -> None:
        self.duration_seconds = round(time.perf_counter() - self._start, 3)
        return False


@dataclass
class RunLogRecord:
    layer: str
    status: str
    source_month: str
    batch_id: str
    run_id: str
    rows_in: int = 0
    rows_out: int = 0
    rows_rejected: int = 0
    duration_seconds: float = 0.0
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error: str = ""
    notes: str = ""

    def as_row(self) -> tuple:
        finished = self.finished_at or utcnow()
        return (
            finished,
            self.layer,
            self.status,
            self.source_month,
            self.batch_id,
            self.run_id,
            int(self.rows_in),
            int(self.rows_out),
            int(self.rows_rejected),
            float(self.duration_seconds),
            self.started_at or finished,
            finished,
            self.error,
            self.notes,
        )


def write_run_log(spark, path: str, record: RunLogRecord) -> None:
    """Append one run-log row, evolving the table's schema if it is older."""
    frame = spark.createDataFrame([record.as_row()], RUN_LOG_SCHEMA)
    (
        frame.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(path)
    )
