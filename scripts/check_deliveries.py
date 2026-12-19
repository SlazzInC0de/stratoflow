"""Check whether every Event Hubs event reached the Function.

Reads the audit/ blobs the Function writes on each delivery (downloaded locally)
and looks for holes in each partition's sequence numbers.

    az storage blob download-batch -s lake -d out/audit --pattern "audit/*" --account-name stratoflowdata --auth-mode key
    python scripts/check_deliveries.py out/audit
"""

from __future__ import annotations

import json
import sys
from collections import defaultdict
from pathlib import Path


def main(root: str) -> int:
    ranges = defaultdict(set)
    attempts = defaultdict(int)
    files = list(Path(root).rglob("*.json"))
    for f in files:
        d = json.loads(f.read_text(encoding="utf-8-sig"))
        if d.get("first_seq") is None:
            continue
        ranges[d["partition"]].add((d["first_seq"], d["last_seq"]))
        attempts[d["attempt"]] += 1
    print(f"{len(files)} deliveries, attempts: {dict(sorted(attempts.items()))}")
    holes_total = 0
    for part in sorted(ranges, key=str):
        spans = sorted(ranges[part])
        covered, holes, expect = 0, [], spans[0][0]
        for lo, hi in spans:
            if lo > expect:
                holes.append((expect, lo - 1))
            expect = max(expect, hi + 1)
            covered += hi - lo + 1
        holes_total += sum(b - a + 1 for a, b in holes)
        print(f"partition {part}: seq {spans[0][0]}-{expect - 1}, {len(spans)} batches, "
              f"{len(holes)} holes {holes[:10]}")
    print("never delivered:", holes_total)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "out/audit"))
