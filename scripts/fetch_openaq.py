"""Download real air-quality readings from the OpenAQ public archive.

The archive is a public S3 bucket, so no API key is needed. Files are one
gzipped CSV per station per day:

    records/csv.gz/locationid={id}/year={yyyy}/month={mm}/location-{id}-{yyyymmdd}.csv.gz

Find station ids on https://explore.openaq.org (open a station; the id is in
the URL), then run for example:

    python scripts/fetch_openaq.py --station 12345:Delhi --station 67890:Bengaluru \\
        --start 2025-11-01 --days 14 --out data/openaq

Output: one CSV per station in --out, with a `city` column added, ready for
`python -m emulator --source replay --data data/openaq/*.csv`.
"""

from __future__ import annotations

import argparse
import gzip
import io
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

import pandas as pd

BASE = "https://openaq-data-archive.s3.amazonaws.com/records/csv.gz"


def day_url(location_id: int, day: date) -> str:
    return (f"{BASE}/locationid={location_id}/year={day:%Y}/month={day:%m}/"
            f"location-{location_id}-{day:%Y%m%d}.csv.gz")


class FetchFailed(Exception):
    """A day that could not be fetched (as opposed to a day with no data)."""


def fetch_day(location_id: int, day: date, attempts: int = 3) -> pd.DataFrame | None:
    """One day's CSV, or None if the archive has no file for it. Transient
    failures are retried; a day that keeps failing raises FetchFailed."""
    if attempts < 1:
        raise ValueError("attempts must be >= 1")
    url = day_url(location_id, day)
    if not url.startswith("https://"):
        raise ValueError(f"refusing non-https URL: {url}")
    for attempt in range(1, attempts + 1):
        try:
            with urlopen(url, timeout=30) as resp:  # nosec B310: fixed https URL
                return pd.read_csv(io.BytesIO(gzip.decompress(resp.read())))
        except HTTPError as err:
            if err.code in (403, 404):  # no file for that day
                return None
            error = err
        except (URLError, TimeoutError, OSError) as err:
            error = err
        if attempt < attempts:
            time.sleep(2 ** attempt)
    raise FetchFailed(f"station {location_id} {day}: failed after {attempts} tries ({error})")


def parse_station(spec: str) -> tuple[int, str]:
    sid, _, city = spec.partition(":")
    return int(sid), (city or f"station-{sid}")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Fetch OpenAQ archive data")
    p.add_argument("--station", action="append", required=True, help="ID:City, repeatable")
    p.add_argument("--start", required=True, type=date.fromisoformat)
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--out", default="data/openaq")
    args = p.parse_args(argv)

    try:
        stations = [parse_station(spec) for spec in args.station]  # fail fast on a typo
    except ValueError:
        p.error("--station must look like 12345:Delhi")
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for sid, city in stations:
        path = out / f"station_{sid}.csv"
        frames, failed = [], 0
        for i in range(args.days):
            try:
                df = fetch_day(sid, args.start + timedelta(days=i))
            except FetchFailed as err:
                failed += 1
                print(f"[warn] {err}; day skipped", file=sys.stderr)
                continue
            if df is not None:
                frames.append(df)
        if not frames:
            if failed:  # network trouble, not an empty range: keep whatever is on disk
                print(f"[skip] station {sid}: {failed} day(s) failed, existing file left untouched", file=sys.stderr)
                continue
            path.unlink(missing_ok=True)  # confirmed empty: don't leave an older run's file to be replayed
            print(f"[skip] station {sid}: no data in range", file=sys.stderr)
            continue
        data = pd.concat(frames, ignore_index=True)
        data["city"] = city
        data.to_csv(path, index=False)
        print(f"[ok] station {sid} ({city}): {len(data):,} rows -> {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
