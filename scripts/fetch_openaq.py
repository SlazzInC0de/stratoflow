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
from datetime import date, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

import pandas as pd

BASE = "https://openaq-data-archive.s3.amazonaws.com/records/csv.gz"


def day_url(location_id: int, day: date) -> str:
    return (f"{BASE}/locationid={location_id}/year={day:%Y}/month={day:%m}/"
            f"location-{location_id}-{day:%Y%m%d}.csv.gz")


def fetch_day(location_id: int, day: date) -> pd.DataFrame | None:
    try:
        with urlopen(day_url(location_id, day), timeout=30) as resp:
            raw = gzip.decompress(resp.read())
    except HTTPError as err:
        if err.code in (403, 404):  # no file for that day
            return None
        raise
    return pd.read_csv(io.BytesIO(raw))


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

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for spec in args.station:
        sid, city = parse_station(spec)
        frames = []
        for i in range(args.days):
            df = fetch_day(sid, args.start + timedelta(days=i))
            if df is not None:
                frames.append(df)
        if not frames:
            print(f"[skip] station {sid}: no data in range", file=sys.stderr)
            continue
        data = pd.concat(frames, ignore_index=True)
        data["city"] = city
        path = out / f"station_{sid}.csv"
        data.to_csv(path, index=False)
        print(f"[ok] station {sid} ({city}): {len(data):,} rows -> {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
