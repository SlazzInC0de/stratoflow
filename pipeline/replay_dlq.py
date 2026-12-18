"""Replay dead-lettered packets after a fix.

Dead-lettered packets are kept raw, so once the cause is fixed (a new sensor
alias, a validation bug) they can be pushed through the normal processor
again. Dedup keys, the watermark and per-device sequence maxima are rebuilt
from the lake first, so replay never re-lands a row that already made it and
replayed rows are flagged late / out of order like any other. DLQ files move
to `dlq_archive/` only after the replay batch has been written; packets that
still fail land in a fresh DLQ file with their reason.

    python -m pipeline.replay_dlq --lake out/lake --map-sensor pm2.5_raw=pm25
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pyarrow.dataset as ds

from pipeline.processor import StreamProcessor
from pipeline.state import MemoryStore
from pipeline.writers import LocalWriter


def repair(raw: str, sensor_map: dict[str, str]) -> str:
    """Apply known fixes; anything unparseable is passed through unchanged."""
    try:
        body = json.loads(raw)
    except json.JSONDecodeError:
        return raw
    sensor = body.get("sensor_type") if isinstance(body, dict) else None
    if isinstance(sensor, str) and sensor in sensor_map:
        body["sensor_type"] = sensor_map[body["sensor_type"]]
        return json.dumps(body, separators=(",", ":"))
    return raw


def replay(lake: str | Path, sensor_map: dict[str, str] | None = None) -> dict:
    lake = Path(lake)
    dlq_files = sorted((lake / "dlq").rglob("*.jsonl")) if (lake / "dlq").exists() else []
    # batches the Function parked after running out of retries (same line format)
    dlq_files += sorted((lake / "failed_batches").rglob("*.jsonl")) if (lake / "failed_batches").exists() else []
    if not dlq_files:
        return {"replayed": 0, "recovered": 0, "still_failing": 0}

    store = MemoryStore()
    readings = lake / "readings"
    if readings.exists():
        t = ds.dataset(readings, format="parquet", partitioning="hive").to_table(
            columns=["device_id", "seq", "batch_id", "event_time"])
        devices, seqs, batches = (t.column(c).to_pylist() for c in ("device_id", "seq", "batch_id"))
        times = t.column("event_time").to_pylist()
        maxima: dict[str, int] = {}
        marks: dict = {}
        for device, seq, batch, et in zip(devices, seqs, batches, times):
            store.commit([(device, seq)], batch)
            maxima[device] = max(maxima.get(device, 0), seq)
            if device not in marks or et > marks[device]:
                marks[device] = et
        store.advance_device_max(maxima)
        store.advance_device_hw(marks)
        if t.num_rows:
            store.advance_watermark(max(times))

    packets = []
    for f in dlq_files:
        packets += [repair(json.loads(line)["raw"], sensor_map or {}) for line in f.open() if line.strip()]

    res = StreamProcessor(store, LocalWriter(lake)).process_batch(packets)
    for f in dlq_files:  # archive only once the replay is safely written
        target = lake / "dlq_archive" / f.relative_to(lake)
        target.parent.mkdir(parents=True, exist_ok=True)
        f.rename(target)
    return {"replayed": len(packets), "recovered": res.landed, "duplicates_skipped": res.duplicates,
            "still_failing": res.dead_lettered, "reasons": res.reasons}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Replay dead-lettered packets")
    p.add_argument("--lake", required=True)
    p.add_argument("--map-sensor", action="append", default=[], help="OLD=NEW sensor_type alias")
    args = p.parse_args(argv)
    sensor_map = dict(m.split("=", 1) for m in args.map_sensor)
    print(json.dumps(replay(args.lake, sensor_map), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
