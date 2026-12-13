#!/usr/bin/env python3
"""Download NYC TLC yellow taxi trip data and the taxi zone lookup.

Examples
--------
    python scripts/download_tlc_data.py --month 2024-01
    python scripts/download_tlc_data.py --start 2024-01 --end 2024-03
    python scripts/download_tlc_data.py --zone-lookup-only
    python scripts/download_tlc_data.py --month 2024-01 \
        --upload-to abfss://landing@myaccount.dfs.core.windows.net/yellow

Files land in ``data/landing/`` by default:

    data/landing/yellow_tripdata_2024-01.parquet
    data/landing/taxi_zone_lookup.csv

The bucket is the public TLC CDN that the official "TLC Trip Record Data"
page links to, so no credentials are needed. Files are downloaded to a
temporary name and renamed at the end, so an interrupted download never
leaves a half-written parquet behind.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

TRIP_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def month_range(start: str, end: str) -> list[str]:
    """Return ['2024-01', '2024-02', ...] for an inclusive month range."""
    def parse(value: str) -> tuple[int, int]:
        year, month = value.split("-")
        return int(year), int(month)

    start_year, start_month = parse(start)
    end_year, end_month = parse(end)
    months: list[str] = []
    year, month = start_year, start_month
    while (year, month) <= (end_year, end_month):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month == 13:
            year, month = year + 1, 1
    return months


def download(url: str, destination: Path, retries: int = 3) -> Path:
    """Download ``url`` to ``destination`` unless it is already there."""
    if destination.exists() and destination.stat().st_size > 0:
        print(f"skip (already downloaded): {destination.name}")
        return destination

    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_suffix(destination.suffix + ".part")

    for attempt in range(1, retries + 1):
        try:
            print(f"downloading {url}")
            with urllib.request.urlopen(url, timeout=120) as response:
                expected = response.headers.get("Content-Length")
                written = 0
                with open(partial, "wb") as handle:
                    while chunk := response.read(1024 * 1024):
                        handle.write(chunk)
                        written += len(chunk)
            if expected is not None and written != int(expected):
                raise IOError(f"incomplete download: {written} of {expected} bytes")
            partial.replace(destination)
            print(f"  saved {destination} ({written / 1_048_576:.1f} MB)")
            return destination
        except (urllib.error.URLError, IOError) as error:
            if partial.exists():
                partial.unlink()
            if attempt == retries:
                raise
            wait = 5 * attempt
            print(f"  attempt {attempt} failed ({error}); retrying in {wait}s", file=sys.stderr)
            time.sleep(wait)

    return destination


def parse_abfss(destination: str) -> tuple[str, str, str]:
    """``abfss://container@account.dfs.core.windows.net/dir`` -> (url, container, dir)."""
    prefix = "abfss://"
    if not destination.startswith(prefix):
        raise ValueError(
            "destination must be an abfss:// URL, for example "
            "abfss://landing@myaccount.dfs.core.windows.net/yellow"
        )
    container, _, remainder = destination[len(prefix) :].partition("@")
    host, _, directory = remainder.partition("/")
    if not container or not host:
        raise ValueError(f"could not read a container and host out of {destination!r}")
    return f"https://{host}", container, directory.strip("/")


def upload(local_path: Path, destination: str) -> None:
    """Copy a local file to ADLS Gen2 using the caller's identity.

    No key and no SAS token: the credential comes from
    ``tlc_pipeline.secrets.azure_credential()``, which prefers a managed identity
    and falls back to the developer's ``az login``. That keeps the secret out of
    the command line, the shell history and this file.

    Requires ``azure-identity`` and ``azure-storage-file-datalake``
    (see requirements.txt).
    """
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
    try:
        from azure.storage.filedatalake import DataLakeServiceClient
    except ImportError as error:  # pragma: no cover - optional dependency
        raise SystemExit(
            "uploading needs azure-identity and azure-storage-file-datalake: "
            "pip install azure-identity azure-storage-file-datalake"
        ) from error

    from tlc_pipeline.secrets import azure_credential

    account_url, container, directory = parse_abfss(destination)
    service = DataLakeServiceClient(account_url=account_url, credential=azure_credential())
    file_system = service.get_file_system_client(container)
    target = file_system.get_directory_client(directory) if directory else file_system.get_root_directory_client()
    with open(local_path, "rb") as handle:
        target.get_file_client(local_path.name).upload_data(handle, overwrite=True)
    print(f"  uploaded to {destination.rstrip('/')}/{local_path.name}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--month", help="single month to download, YYYY-MM")
    parser.add_argument("--start", help="first month of a range, YYYY-MM")
    parser.add_argument("--end", help="last month of a range, YYYY-MM")
    parser.add_argument("--out", default="data/landing", help="output directory (default: data/landing)")
    parser.add_argument("--zone-lookup-only", action="store_true", help="only download taxi_zone_lookup.csv")
    parser.add_argument("--no-zone-lookup", action="store_true", help="skip taxi_zone_lookup.csv")
    parser.add_argument("--upload-to", help="optional abfss:// destination, uploaded with your own identity")
    args = parser.parse_args()

    out_dir = Path(args.out)

    if args.month and (args.start or args.end):
        parser.error("use either --month or --start/--end, not both")
    if args.start and not args.end:
        parser.error("--start needs --end")
    if args.end and not args.start:
        parser.error("--end needs --start")

    months: list[str] = []
    if args.month:
        months = [args.month]
    elif args.start and args.end:
        months = month_range(args.start, args.end)
    elif not args.zone_lookup_only:
        parser.error("give --month, or --start/--end, or --zone-lookup-only")

    downloaded: list[Path] = []
    for month in months:
        url = f"{TRIP_BASE_URL}/yellow_tripdata_{month}.parquet"
        downloaded.append(download(url, out_dir / f"yellow_tripdata_{month}.parquet"))

    if not args.no_zone_lookup:
        downloaded.append(download(ZONE_LOOKUP_URL, out_dir / "taxi_zone_lookup.csv"))

    if args.upload_to:
        for path in downloaded:
            upload(path, args.upload_to)

    print(f"\n{len(downloaded)} file(s) in {out_dir.resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
