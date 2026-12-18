"""Merge the many small per-batch Parquet files in each partition into one.

Streaming writes one file per batch per (date, city), which is great for
safe retries and terrible for query engines: Synapse pays a per-file overhead.
Compaction rewrites each partition as a single file sorted by event time,
dropping any duplicate event_id as a safety net.

    python -m pipeline.compact --lake out/lake [--before 2026-01-02]

Only compact partitions that are closed (older than the high-water mark minus
the allowed lateness). A late event that arrives afterwards just adds a new
part file, which the next compaction folds in.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

COMPACTED = "compacted.parquet"


def compact_partition(folder: Path) -> tuple[int, int, int] | None:
    parts = sorted(folder.glob("*.parquet"))
    if len(parts) <= 1:
        return None
    df = pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)
    before = len(df)
    df = df.drop_duplicates(subset="event_id", keep="first").sort_values("event_time")
    tmp = folder / (COMPACTED + ".tmp")
    df.to_parquet(tmp, engine="pyarrow", index=False)
    for p in parts:
        p.unlink()
    tmp.rename(folder / COMPACTED)
    return len(parts), before, len(df)


def compact(lake: str | Path, before: str | None = None) -> dict:
    root = Path(lake) / "readings"
    report = {"partitions": 0, "files_before": 0, "files_after": 0, "duplicates_removed": 0}
    for folder in sorted(root.glob("date=*/city=*")):
        day = folder.parent.name.split("=", 1)[1]
        if before and day >= before:
            continue
        res = compact_partition(folder)
        if res is None:
            continue
        n_files, rows_in, rows_out = res
        report["partitions"] += 1
        report["files_before"] += n_files
        report["files_after"] += 1
        report["duplicates_removed"] += rows_in - rows_out
    report["total_files_now"] = sum(1 for _ in root.rglob("*.parquet"))
    return report


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Compact streaming Parquet partitions")
    p.add_argument("--lake", required=True)
    p.add_argument("--before", default=None, help="Only partitions with date < this (YYYY-MM-DD)")
    args = p.parse_args(argv)
    print(json.dumps(compact(args.lake, args.before), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
