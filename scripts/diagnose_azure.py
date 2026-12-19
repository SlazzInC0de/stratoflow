"""Run the streaming processor on this machine against the real Azure Table and
Blob storage, the way the Function does (one thread per Event Hubs partition,
batches of 100), and print every exception with its traceback.

Writes only to a separate container and table, so the real lake is untouched.

    python scripts/diagnose_azure.py --connection-string "<storage conn string>"
"""

from __future__ import annotations

import argparse
import glob
import hashlib
import sys
import threading
import time
import traceback
from collections import Counter, defaultdict
from datetime import timedelta
from itertools import islice
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from emulator.chaos import ChaosConfig, ChaosEngine  # noqa: E402
from emulator.sources import replay_source  # noqa: E402
from pipeline.processor import StreamProcessor  # noqa: E402
from pipeline.state import TableStore  # noqa: E402
from pipeline.writers import BlobWriter  # noqa: E402
import json  # noqa: E402


def partition_of(packet: str, n: int = 4) -> int:
    try:
        device = json.loads(packet).get("device_id")
    except (ValueError, AttributeError):
        device = None
    if not isinstance(device, str):
        return 0
    return int.from_bytes(hashlib.sha256(device.encode()).digest()[:4], "big") % n


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--connection-string", required=True)
    p.add_argument("--data", default="data/openaq/*.csv")
    p.add_argument("--readings", type=int, default=20000)
    p.add_argument("--container", default="lake-diag")
    p.add_argument("--table", default="dedupdiag")
    args = p.parse_args()

    from azure.storage.blob import BlobServiceClient
    BlobServiceClient.from_connection_string(args.connection_string).get_container_client(args.container)
    try:
        BlobServiceClient.from_connection_string(args.connection_string).create_container(args.container)
    except Exception:  # noqa: BLE001 - already exists
        pass

    files = sorted(glob.glob(args.data))
    engine = ChaosEngine(ChaosConfig.parse("dup=0.02,reorder=0.05,late=0.02,malformed=0.01"))
    packets = list(engine.run(islice(replay_source(files, replicas=10, seed=42), args.readings)))
    m = engine.manifest
    print(f"stream: {len(packets)} packets, expect {m.expected_valid_unique} rows, {m.expected_dead_letters} dead letters")

    parts = defaultdict(list)
    for pk in packets:
        parts[partition_of(pk)].append(pk)

    processor = StreamProcessor(TableStore(args.connection_string, args.table),
                                BlobWriter(args.connection_string, args.container),
                                allowed_lateness=timedelta(minutes=10))
    totals, errors, lock = Counter(), Counter(), threading.Lock()

    def worker(pid: int, items: list[str]) -> None:
        for i in range(0, len(items), 100):
            batch = items[i:i + 100]
            t = time.perf_counter()
            try:
                res = processor.process_batch(batch)
                with lock:
                    totals["batches_ok"] += 1
                    totals["landed"] += res.landed
                    totals["dead"] += res.dead_lettered
                    totals["dups"] += res.duplicates
                    totals["seconds"] += time.perf_counter() - t
            except Exception as err:  # noqa: BLE001
                with lock:
                    totals["batches_failed"] += 1
                    key = f"{type(err).__name__}: {str(err)[:200]}"
                    errors[key] += 1
                    if errors[key] == 1:
                        print(f"\n=== partition {pid}, batch {i // 100}: first time seeing this error ===")
                        traceback.print_exc()

    threads = [threading.Thread(target=worker, args=(pid, items)) for pid, items in parts.items()]
    start = time.perf_counter()
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    print(f"\nfinished in {time.perf_counter() - start:.0f}s")
    print(dict(totals))
    print("errors:", dict(errors) or "none")
    print(f"landed {totals['landed']} of {m.expected_valid_unique}, dead letters {totals['dead']} of {m.expected_dead_letters}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
