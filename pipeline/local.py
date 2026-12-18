"""Run the streaming processor locally over an emulator stream, then reconcile.

    python -m emulator --devices 1000 --chaos dup=0.02,late=0.02,malformed=0.01 \\
        --sink jsonl:out/stream.jsonl --manifest out/manifest.json
    python -m pipeline.local --input out/stream.jsonl --manifest out/manifest.json --out out/lake

Packets are cut into micro-batches the way an Event Hubs trigger delivers
them. `--retry-rate` re-delivers a share of batches a second time, as happens
when a Function crashes after writing but before checkpointing, to show that
retries do not duplicate data.
"""

from __future__ import annotations

import argparse
import json
import random
import shutil
import sys
import time
from datetime import timedelta
from pathlib import Path

from pipeline.processor import StreamProcessor
from pipeline.reconcile import reconcile
from pipeline.state import MemoryStore
from pipeline.writers import LocalWriter


def run(input_path: str, out: str, batch_size: int = 500, retry_rate: float = 0.0,
        lateness_min: float = 10, seed: int = 0, clean: bool = True) -> dict:
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    if not 0.0 <= retry_rate <= 1.0:
        raise ValueError("retry_rate must be between 0 and 1")
    out_dir = Path(out).resolve()
    src = Path(input_path).resolve()
    if out_dir == src or out_dir in src.parents:
        raise ValueError(f"--out ({out_dir}) must not contain the input file")
    if out_dir in (Path.cwd().resolve(), Path.home().resolve()) or out_dir == Path(out_dir.anchor):
        raise ValueError(f"refusing to use {out_dir} as the output folder")
    packets = src.read_text(encoding="utf-8").splitlines()  # read before any cleanup
    if clean and out_dir.exists():
        shutil.rmtree(out_dir)
    processor = StreamProcessor(MemoryStore(), LocalWriter(out_dir),
                                allowed_lateness=timedelta(minutes=lateness_min))
    rng = random.Random(seed)
    totals = {"batches": 0, "retried_batches": 0, "received": 0, "landed": 0, "duplicates": 0,
              "dead_lettered": 0, "late": 0, "out_of_order": 0}
    reasons: dict[str, int] = {}

    start = time.perf_counter()
    for i in range(0, len(packets), batch_size):
        batch = packets[i:i + batch_size]
        attempts = 2 if rng.random() < retry_rate else 1
        for attempt in range(attempts):
            res = processor.process_batch(batch)
            if attempt == 0:
                totals["batches"] += 1
                totals["received"] += res.received
                for k in ("landed", "duplicates", "dead_lettered", "late", "out_of_order"):
                    totals[k] += getattr(res, k)
                for k, v in res.reasons.items():
                    reasons[k] = reasons.get(k, 0) + v
            else:
                totals["retried_batches"] += 1
    elapsed = time.perf_counter() - start
    totals["reasons"] = reasons
    totals["elapsed_s"] = round(elapsed, 2)
    totals["throughput_eps"] = round(totals["received"] / elapsed) if elapsed else None
    return totals


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Local streaming run + reconciliation")
    p.add_argument("--input", required=True)
    p.add_argument("--out", default="out/lake")
    p.add_argument("--manifest", default=None)
    p.add_argument("--batch-size", type=int, default=500)
    p.add_argument("--retry-rate", type=float, default=0.0)
    p.add_argument("--lateness-min", type=float, default=10)
    args = p.parse_args(argv)

    report = {"run": run(args.input, args.out, args.batch_size, args.retry_rate, args.lateness_min)}
    ok = True
    if args.manifest:
        report["reconciliation"] = reconcile(args.out, json.loads(Path(args.manifest).read_text()))
        ok = report["reconciliation"]["passed"]
    print(json.dumps(report, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
