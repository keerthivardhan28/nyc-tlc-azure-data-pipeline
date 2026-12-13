#!/usr/bin/env python3
"""Generate a synthetic month of NYC yellow taxi data in the real TLC schema.

Why this exists: the real monthly files are 40-100 MB and need an internet
connection. This script writes a small parquet file with the same column names
and types as ``yellow_tripdata_YYYY-MM.parquet``, plus a controlled share of
dirty records, so you can run and test the notebooks (and see the data quality
rules in the silver layer actually fire) without downloading anything.

    python scripts/generate_sample_data.py --month 2024-01 --rows 50000
    python scripts/generate_sample_data.py --month 2024-01 --rows 50000 --dirty-share 0.05

The output is synthetic. Nothing here is real trip data.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

# A handful of real TLC taxi zone ids (1 = Newark Airport, 132 = JFK,
# 138 = LaGuardia, 161 = Midtown Center, 236 = Upper East Side North, ...).
PICKUP_ZONES = [132, 138, 161, 162, 163, 164, 186, 230, 234, 236, 237, 239, 249, 261, 1, 7, 79]
DROP_OFF_ZONES = [132, 138, 161, 162, 186, 230, 236, 237, 79, 4, 13, 45, 68, 90, 113, 148, 231]
VENDOR_IDS = [1, 2]
PAYMENT_TYPES = [1, 2, 1, 1, 2, 0, 3, 4]


def build_frame(month: str, rows: int, dirty_share: float, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    start = pd.Timestamp(f"{month}-01")
    end = start + pd.offsets.MonthBegin(1)

    # Real taxi demand is not uniform: weight the hour of day.
    hour_weights = np.array(
        [1, 1, 1, 1, 2, 3, 5, 8, 10, 9, 8, 8, 9, 9, 9, 9, 10, 12, 13, 12, 11, 10, 8, 5],
        dtype=float,
    )
    hour_weights /= hour_weights.sum()
    hours = rng.choice(24, size=rows, p=hour_weights)
    day_offsets = rng.integers(0, (end - start).days, size=rows)
    minutes = rng.integers(0, 60, size=rows)

    pickup = start + pd.to_timedelta(day_offsets, unit="D") + pd.to_timedelta(hours, unit="h") + pd.to_timedelta(minutes, unit="m")
    duration_min = np.clip(rng.lognormal(mean=2.6, sigma=0.55, size=rows), 1, 180).round(1)
    dropoff = pickup + pd.to_timedelta(duration_min, unit="m")

    distance = np.clip(duration_min / rng.uniform(8, 22, size=rows), 0.1, 40).round(2)
    fare = np.maximum(3.0, (2.5 + distance * rng.uniform(2.2, 3.2, size=rows))).round(2)
    extra = np.where(rng.random(rows) < 0.25, 0.5, 0.0)
    mta_tax = np.full(rows, 0.5)
    tolls = np.where(rng.random(rows) < 0.08, rng.choice([5.54, 6.94, 9.11], size=rows), 0.0)
    improvement = np.full(rows, 1.0)
    congestion = np.where(rng.random(rows) < 0.9, 2.5, 0.0)
    pickup_zone_ids = rng.choice(PICKUP_ZONES, size=rows)
    airport_fee = np.where(np.isin(pickup_zone_ids, [132, 138]), 1.75, 0.0)
    tip_rate = np.where(rng.random(rows) < 0.7, rng.uniform(0.05, 0.3, size=rows), 0.0)
    tip = (fare * tip_rate).round(2)
    total = (fare + extra + mta_tax + tip + tolls + improvement + congestion + airport_fee).round(2)

    frame = pd.DataFrame(
        {
            "VendorID": rng.choice(VENDOR_IDS, size=rows),
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": dropoff,
            "passenger_count": rng.choice([1, 1, 1, 2, 2, 3, 4, 5, 6], size=rows),
            "trip_distance": distance,
            "RatecodeID": rng.choice([1, 1, 1, 1, 2, 3, 4, 5, 6], size=rows),
            "store_and_fwd_flag": np.where(rng.random(rows) < 0.03, "Y", "N"),
            "PULocationID": pickup_zone_ids,
            "DOLocationID": rng.choice(DROP_OFF_ZONES, size=rows),
            "payment_type": rng.choice(PAYMENT_TYPES, size=rows),
            "fare_amount": fare,
            "extra": extra,
            "mta_tax": mta_tax,
            "tip_amount": tip,
            "tolls_amount": tolls,
            "improvement_surcharge": improvement,
            "total_amount": total,
            "congestion_surcharge": congestion,
            "airport_fee": airport_fee,
        }
    )

    return dirty_rows(frame, dirty_share, rng, start, end)


def dirty_rows(frame: pd.DataFrame, share: float, rng: np.random.Generator, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    """Break a controlled share of rows the way real TLC files are broken."""
    frame = frame.copy()
    count = int(len(frame) * share)
    if count == 0:
        return frame
    picks = rng.choice(frame.index, size=count, replace=False)
    bucket = np.array_split(picks, 6)

    # 1. missing pickup timestamp
    frame.loc[bucket[0], "tpep_pickup_datetime"] = pd.NaT
    # 2. dropoff before pickup
    frame.loc[bucket[1], "tpep_dropoff_datetime"] = frame.loc[bucket[1], "tpep_pickup_datetime"] - pd.Timedelta(minutes=5)
    # 3. negative fare
    frame.loc[bucket[2], "fare_amount"] = -abs(frame.loc[bucket[2], "fare_amount"])
    # 4. zero distance
    frame.loc[bucket[3], "trip_distance"] = 0.0
    # 5. pickup timestamp outside the month (stray records that show up in real files)
    frame.loc[bucket[4], "tpep_pickup_datetime"] = start - pd.Timedelta(days=45)
    frame.loc[bucket[4], "tpep_dropoff_datetime"] = start - pd.Timedelta(days=45) + pd.Timedelta(minutes=20)
    # 6. exact duplicates of earlier rows
    duplicates = frame.loc[bucket[5]].copy()
    frame = pd.concat([frame, duplicates], ignore_index=True)

    return frame


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--month", default="2024-01", help="month to generate, YYYY-MM (default: 2024-01)")
    parser.add_argument("--rows", type=int, default=50_000, help="number of clean rows (default: 50000)")
    parser.add_argument("--dirty-share", type=float, default=0.03, help="share of rows to break on purpose (default: 0.03)")
    parser.add_argument("--seed", type=int, default=42, help="random seed (default: 42)")
    parser.add_argument("--out", default="data/landing", help="output directory (default: data/landing)")
    args = parser.parse_args()

    frame = build_frame(args.month, args.rows, args.dirty_share, args.seed)

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"yellow_tripdata_{args.month}.parquet"
    # Timestamps are written with millisecond precision on purpose: pyarrow's
    # default is nanoseconds, which Spark 3.x cannot read ("Illegal Parquet
    # type: INT64 (TIMESTAMP(NANOS,false))"). The real TLC files are
    # millisecond too, so this also keeps the sample faithful.
    frame.to_parquet(path, index=False, coerce_timestamps="ms")

    print(f"wrote {path} ({len(frame):,} rows, {path.stat().st_size / 1_048_576:.2f} MB)")
    print("columns:", ", ".join(frame.columns))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
