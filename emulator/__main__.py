"""CLI: python -m emulator --help

Examples
--------
Synthetic fleet, clean stream, to a file:
    python -m emulator --source synthetic --devices 100 --sink jsonl:out/clean.jsonl

Replay real OpenAQ data as 50 devices per station, with chaos, at 500 packets/s:
    python -m emulator --source replay --data data/openaq/*.csv --replicas 50 \\
        --chaos dup=0.02,reorder=0.05,late=0.02,malformed=0.01,dropout=0.001 \\
        --rate 500 --sink eventhub --manifest out/manifest.json
"""

from __future__ import annotations

import argparse
import glob
import json
import sys
import time
from itertools import islice
from pathlib import Path

from emulator.chaos import ChaosConfig, ChaosEngine
from emulator.sinks import make_sink
from emulator.sources import replay_source, synthetic_source


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="emulator", description="StratoFlow device-fleet emulator")
    p.add_argument("--source", choices=["replay", "synthetic"], default="synthetic")
    p.add_argument("--data", nargs="*", default=[], help="Replay CSV files or globs")
    p.add_argument("--replicas", type=int, default=1, help="Virtual devices per real station")
    p.add_argument("--devices", type=int, default=50, help="Synthetic fleet size")
    p.add_argument("--hours", type=int, default=24, help="Synthetic hours of data")
    p.add_argument("--chaos", default="", help="e.g. dup=0.02,late=0.05,malformed=0.01")
    p.add_argument("--rate", type=float, default=0, help="Packets per second (0 = as fast as possible)")
    p.add_argument("--max-readings", type=int, default=None, help="Stop after N source readings")
    p.add_argument("--sink", default="stdout", help="stdout | jsonl:PATH | eventhub")
    p.add_argument("--manifest", default=None, help="Write the ground-truth manifest JSON here")
    p.add_argument("--seed", type=int, default=42)
    return p


def run(args: argparse.Namespace) -> dict:
    if args.source == "replay":
        files = [f for pattern in args.data for f in sorted(glob.glob(pattern))]
        if not files:
            raise SystemExit("--source replay needs --data files (run scripts/fetch_openaq.py first)")
        readings = replay_source(files, replicas=args.replicas, seed=args.seed)
    else:
        readings = synthetic_source(devices=args.devices, hours=args.hours, seed=args.seed)
    if args.max_readings is not None:
        if args.max_readings < 0:
            raise SystemExit("--max-readings must be >= 0")
        readings = islice(readings, args.max_readings)
    if args.rate < 0:
        raise SystemExit("--rate must be >= 0 (0 means as fast as possible)")

    config = ChaosConfig.parse(args.chaos)
    config.seed = args.seed
    engine = ChaosEngine(config)
    sink = make_sink(args.sink)

    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    start = time.perf_counter()
    next_send = start
    try:
        for packet in engine.run(readings):
            if interval:
                now = time.perf_counter()
                if next_send > now:
                    time.sleep(next_send - now)
                else:
                    next_send = now  # fell behind (slow source or sink): don't burst to catch up
                next_send += interval
            sink.send(packet)
    finally:
        sink.close()
    elapsed = time.perf_counter() - start

    report = engine.manifest.to_dict()
    report["elapsed_s"] = round(elapsed, 3)
    report["achieved_rate_pps"] = round(report["packets"] / elapsed, 1) if elapsed else None
    report["chaos"] = {k: v for k, v in vars(config).items()}

    if args.manifest:
        Path(args.manifest).parent.mkdir(parents=True, exist_ok=True)
        Path(args.manifest).write_text(json.dumps(report, indent=2))
    return report


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    report = run(args)
    print(json.dumps(report, indent=2), file=sys.stderr)


if __name__ == "__main__":
    main()
