"""Measure what partitioning buys a pay-per-scan engine like Synapse Serverless.

Builds one dataset in three layouts and runs the same dashboard-style query on
each ("hourly average PM2.5 for one city on one day"):

  csv          one CSV file: every byte is read
  flat         one Parquet file: only the needed columns are read
  partitioned  Parquet partitioned by date and city (compacted, one file per
               partition): only the needed columns of the matching partition

"Bytes scanned" is computed from Parquet metadata as the compressed size of
the column chunks a columnar engine must read, which is how Synapse Serverless
bills (USD 5 per TB, 10 MB minimum per query). The query is also executed with
DuckDB on each layout to check the answers match and to time it.

    python scripts/benchmark_partitioning.py --devices 500 --days 14
    python scripts/benchmark_partitioning.py --data "data/openaq/*.csv" --replicas 20 --city Delhi
"""

from __future__ import annotations

import argparse
import glob
import json
import shutil
import sys
import time
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from emulator.sources import replay_source, synthetic_source  # noqa: E402
from pipeline.processor import city_slug  # noqa: E402

QUERY_COLUMNS = ["sensor_type", "value", "event_time"]  # + city/date filters
USD_PER_TB = 5.0


def build_frame(devices: int, days: int, data: list[str] | None = None, replicas: int = 1) -> pd.DataFrame:
    source = replay_source(data, replicas=replicas) if data else synthetic_source(devices=devices, hours=24 * days)
    rows = [r.__dict__ for r in source]
    df = pd.DataFrame(rows)
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    df["date"] = df["event_time"].dt.strftime("%Y-%m-%d")
    df["city_slug"] = df["city"].map(city_slug)
    return df


def column_bytes(files: list[Path], columns: list[str]) -> int:
    total = 0
    for f in files:
        meta = pq.ParquetFile(f).metadata
        names = [meta.schema.column(i).name for i in range(meta.num_columns)]
        for rg in range(meta.num_row_groups):
            for i, name in enumerate(names):
                if name in columns:
                    total += meta.row_group(rg).column(i).total_compressed_size
    return total


def timed(sql: str, repeat: int = 3) -> tuple[pd.DataFrame, float]:
    best, result = float("inf"), None
    for _ in range(repeat):
        t = time.perf_counter()
        result = duckdb.sql(sql).df()
        best = min(best, time.perf_counter() - t)
    return result, best


def run(devices: int, days: int, out: Path, city: str = "Delhi",
        data: list[str] | None = None, replicas: int = 1) -> dict:
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    df = build_frame(devices, days, data, replicas)
    dates = sorted(df["date"].unique())
    day = dates[len(dates) // 2]
    slug = city_slug(city)

    csv_path = out / "flat.csv"
    df.drop(columns=["date", "city_slug"]).to_csv(csv_path, index=False)
    flat_path = out / "flat.parquet"
    df.drop(columns=["date", "city_slug"]).to_parquet(flat_path, index=False)
    part_root = out / "partitioned"
    table = pa.Table.from_pandas(df.drop(columns=["city"]).rename(columns={"city_slug": "city"}),
                                 preserve_index=False)
    ds.write_dataset(table, part_root, format="parquet", partitioning=["date", "city"],
                     partitioning_flavor="hive", existing_data_behavior="overwrite_or_ignore")
    part_files = sorted((part_root / f"date={day}" / f"city={slug}").glob("*.parquet"))

    scans = {
        "csv": csv_path.stat().st_size,
        "flat": column_bytes([flat_path], QUERY_COLUMNS + ["city"]),
        "partitioned": column_bytes(part_files, QUERY_COLUMNS),
    }

    hourly = ("SELECT date_trunc('hour', event_time) AS hour, round(avg(value), 2) AS avg_pm25 "
              "FROM {src} WHERE sensor_type = 'pm25' AND {filt} GROUP BY 1 ORDER BY 1")
    nxt = (pd.Timestamp(day) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    time_filter = f"event_time >= TIMESTAMPTZ '{day} 00:00:00+00' AND event_time < TIMESTAMPTZ '{nxt} 00:00:00+00'"
    queries = {
        "csv": hourly.format(src=f"read_csv_auto('{csv_path}')", filt=f"city = '{city}' AND {time_filter}"),
        "flat": hourly.format(src=f"'{flat_path}'", filt=f"city = '{city}' AND {time_filter}"),
        "partitioned": hourly.format(src=f"read_parquet('{part_root}/*/*/*.parquet', hive_partitioning=true)",
                                     filt=f"date = '{day}' AND city = '{slug}'"),
    }
    results, timings = {}, {}
    for name, sql in queries.items():
        results[name], timings[name] = timed(sql)
    same = all(results[n]["avg_pm25"].round(1).equals(results["csv"]["avg_pm25"].round(1)) for n in results)

    report = {
        "rows": len(df), "source": "openaq replay" if data else "synthetic",
        "devices": int(df["device_id"].nunique()), "days": len(dates), "query": f"hourly avg PM2.5, {city}, {day}",
        "answers_match": bool(same), "partition_files": sum(1 for _ in part_root.rglob("*.parquet")),
        "layouts": {},
    }
    for name in scans:
        report["layouts"][name] = {
            "bytes_scanned": scans[name],
            "vs_csv_pct": round(100 * (1 - scans[name] / scans["csv"]), 2),
            "usd_per_1k_queries_at_synapse_rates": round(max(scans[name], 10 * 2**20) / 1e12 * USD_PER_TB * 1000, 4),
            "duckdb_ms": round(timings[name] * 1000, 1),
        }
    report["partitioned_vs_flat_parquet_pct"] = round(100 * (1 - scans["partitioned"] / scans["flat"]), 2)
    return report


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Partitioning benchmark")
    p.add_argument("--devices", type=int, default=500)
    p.add_argument("--days", type=int, default=14)
    p.add_argument("--out", default="out/bench")
    p.add_argument("--data", nargs="*", default=None, help="OpenAQ replay CSVs (default: synthetic data)")
    p.add_argument("--replicas", type=int, default=1, help="Virtual devices per real station")
    p.add_argument("--city", default="Delhi", help="City name to query (must exist in the data)")
    args = p.parse_args(argv)
    files = [f for pattern in (args.data or []) for f in sorted(glob.glob(pattern))] or None
    print(json.dumps(run(args.devices, args.days, Path(args.out), args.city, files, args.replicas), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
