"""Merge the many small per-batch Parquet files in each partition into one.

Streaming writes one file per batch per (date, city), which is great for
safe retries and terrible for query engines: Synapse pays a per-file overhead.
Compaction rewrites each closed partition as a single file sorted by event
time, dropping any duplicate event_id as a safety net.

    python -m pipeline.compact --lake out/lake [--before 2026-01-02]

Which partitions are closed: by default, every date at least two days older
than the newest date in the lake. Event Hubs keeps events for one day on the
Basic tier, so no batch for those dates can be redelivered after compaction,
which would otherwise land beside the compacted file again.

Order of operations keeps data safe: the compacted file is fully written
(under a new name, atomically) before any part file is removed. A crash in
between leaves duplicates, never a gap, and the next run removes them.

This works on a local folder (the dev lake, or the Azure container synced down
with `az storage blob download-batch` / `azcopy sync`).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

PREFIX = "compacted-"


def compact_partition(folder: Path) -> tuple[int, int, int] | None:
    parts = sorted(folder.glob("*.parquet"))
    if len(parts) <= 1:
        return None
    df = pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)
    before = len(df)
    df = df.drop_duplicates(subset="event_id", keep="first").sort_values(["event_time", "event_id"])
    digest = hashlib.sha256("\n".join(df["event_id"]).encode()).hexdigest()[:16]
    target = folder / f"{PREFIX}{digest}.parquet"
    tmp = folder / f".{target.name}.tmp"
    df.to_parquet(tmp, engine="pyarrow", index=False)
    os.replace(tmp, target)          # 1. the merged file is complete and visible
    for p in parts:                  # 2. only now remove what it replaces
        if p != target:
            p.unlink(missing_ok=True)
    return len(parts), before, len(df)


def default_cutoff(root: Path) -> str | None:
    days = sorted(d.name.split("=", 1)[1] for d in root.glob("date=*"))
    if not days:
        return None
    return (date.fromisoformat(days[-1]) - timedelta(days=1)).isoformat()


def compact(lake: str | Path, before: str | None = None) -> dict:
    root = Path(lake) / "readings"
    cutoff = before or default_cutoff(root)
    report = {"cutoff": cutoff, "partitions": 0, "files_before": 0, "files_after": 0, "duplicates_removed": 0}
    for folder in sorted(root.glob("date=*/city=*")):
        day = folder.parent.name.split("=", 1)[1]
        if cutoff is None or day >= cutoff:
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
    p = argparse.ArgumentParser(description="Compact closed streaming Parquet partitions")
    p.add_argument("--lake", required=True)
    p.add_argument("--before", default=None,
                   help="Compact dates < this (YYYY-MM-DD). Default: two days before the newest date")
    args = p.parse_args(argv)
    print(json.dumps(compact(args.lake, args.before), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
