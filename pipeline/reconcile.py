"""Check what the pipeline landed against the emulator's ground-truth manifest.

    python -m pipeline.reconcile --lake out/lake --manifest out/manifest.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pyarrow.dataset as ds


def lake_stats(lake: str | Path) -> dict:
    lake = Path(lake)
    readings_dir = lake / "readings"
    rows = unique = late = files = 0
    if readings_dir.exists():
        dataset = ds.dataset(readings_dir, format="parquet", partitioning="hive")
        table = dataset.to_table(columns=["event_id", "is_late"])
        rows = table.num_rows
        unique = len(set(table.column("event_id").to_pylist()))
        late = sum(table.column("is_late").to_pylist())
        files = len(dataset.files)
    dlq = sum(sum(1 for line in f.open() if line.strip()) for f in (lake / "dlq").rglob("*.jsonl")) \
        if (lake / "dlq").exists() else 0
    return {"rows": rows, "unique_events": unique, "duplicate_rows": rows - unique,
            "late_rows": late, "dead_lettered": dlq, "parquet_files": files}


def reconcile(lake: str | Path, manifest: dict) -> dict:
    stats = lake_stats(lake)
    # older manifests have no source-fault accounting
    expected_dead = manifest.get("expected_dead_letters", manifest["malformed_total"])
    checks = {
        "no_duplicates_landed": stats["duplicate_rows"] == 0,
        "every_valid_event_landed": stats["unique_events"] == manifest["expected_valid_unique"],
        "every_bad_packet_dead_lettered": stats["dead_lettered"] == expected_dead,
    }
    expected = {"valid_unique": manifest["expected_valid_unique"], "dead_letters": expected_dead,
                "of_which_source_faults": manifest.get("source_faults_total", 0)}
    return {"lake": stats, "expected": expected, "checks": checks, "passed": all(checks.values())}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Reconcile the lake against an emulator manifest")
    p.add_argument("--lake", required=True)
    p.add_argument("--manifest", required=True)
    args = p.parse_args(argv)
    report = reconcile(args.lake, json.loads(Path(args.manifest).read_text()))
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
