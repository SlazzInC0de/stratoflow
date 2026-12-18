"""Micro-batch stream processor.

For each batch of raw packets (one Event Hubs trigger invocation):

1. Validate every packet; failures go to the dead-letter store with a reason.
2. Drop duplicates: within the batch, and against keys committed by *other*
   batches. Keys this same batch committed on an earlier attempt are kept, so
   a retry rewrites the same rows instead of losing them.
3. Flag late events (event time behind the high-water mark minus the allowed
   lateness) and out-of-order events (seq below the device's highest seen).
   Late events are still landed, in the partition of the day they happened.
4. Write Parquet partitioned by event date and city, with a deterministic file
   name per batch so re-processing overwrites instead of duplicating.
5. Only then commit the dedup keys and advance the high-water mark.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
from collections import defaultdict
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta, timezone

import pandas as pd

from pipeline.state import StateStore
from pipeline.validation import validate
from pipeline.writers import Writer


def city_slug(city: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", city.lower()).strip("_") or "unknown"


def batch_id_for(packets: list[str]) -> str:
    h = hashlib.sha1()
    for p in packets:
        h.update(p.encode("utf-8", "replace"))
        h.update(b"\n")
    return h.hexdigest()[:16]


@dataclass
class BatchResult:
    batch_id: str
    received: int = 0
    landed: int = 0
    duplicates: int = 0
    dead_lettered: int = 0
    late: int = 0
    out_of_order: int = 0
    reasons: dict = field(default_factory=dict)
    files: list = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


class StreamProcessor:
    def __init__(self, store: StateStore, writer: Writer,
                 allowed_lateness: timedelta = timedelta(minutes=10)) -> None:
        self.store = store
        self.writer = writer
        self.allowed_lateness = allowed_lateness
        self._max_seq: dict[str, int] = {}
        self._last_batch: tuple[str, dict[str, int]] | None = None  # (batch_id, max_seq before it)

    def process_batch(self, packets: list[str], batch_id: str | None = None,
                      received_at: datetime | None = None) -> BatchResult:
        batch_id = batch_id or batch_id_for(packets)
        received_at = received_at or datetime.now(timezone.utc)
        result = BatchResult(batch_id=batch_id, received=len(packets))
        reasons: dict[str, int] = defaultdict(int)

        # 1. validate
        records, dead = [], []
        for raw in packets:
            rec, reason = validate(raw)
            if rec is None:
                reasons[reason] += 1
                dead.append({"received_at": received_at.isoformat(), "reason": reason, "raw": raw})
            else:
                records.append(rec)

        # 2. dedup
        committed = self.store.lookup({(r["device_id"], r["seq"]) for r in records})
        seen: set = set()
        fresh = []
        for r in records:
            key = (r["device_id"], r["seq"])
            owner = committed.get(key)
            if key in seen or (owner is not None and owner != batch_id):
                result.duplicates += 1
                continue
            seen.add(key)
            fresh.append(r)

        # 3. lateness and ordering
        state = self.store.get_watermark()
        if state is None:
            start = None
        elif state["batch"] == batch_id:  # retry of the last batch: same starting point
            start = state["prev"]
        else:
            start = state["value"]
        high_water = start
        if self._last_batch and self._last_batch[0] == batch_id:
            self._max_seq = dict(self._last_batch[1])
        self._last_batch = (batch_id, dict(self._max_seq))
        for r in fresh:
            et = r["event_time"]
            r["is_late"] = bool(high_water is not None and et < high_water - self.allowed_lateness)
            if high_water is None or et > high_water:
                high_water = et
            prev = self._max_seq.get(r["device_id"], 0)
            r["is_out_of_order"] = r["seq"] < prev
            self._max_seq[r["device_id"]] = max(prev, r["seq"])
        result.late = sum(r["is_late"] for r in fresh)
        result.out_of_order = sum(r["is_out_of_order"] for r in fresh)

        # 4. write
        if fresh:
            df = pd.DataFrame(fresh)
            df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
            df["ingest_time"] = pd.Timestamp(received_at)
            df["batch_id"] = batch_id
            df["date"] = df["event_time"].dt.strftime("%Y-%m-%d")
            df["city_slug"] = df["city"].map(city_slug)
            # `city` becomes a Hive partition column; keep the display name under another name
            df = df.rename(columns={"city": "city_name"})
            for (day, slug), part in df.groupby(["date", "city_slug"], sort=True):
                path = f"readings/date={day}/city={slug}/part-{batch_id}.parquet"
                buf = io.BytesIO()
                (part.drop(columns=["date", "city_slug"]).sort_values("event_time")
                 .to_parquet(buf, engine="pyarrow", index=False))
                self.writer.write(path, buf.getvalue())
                result.files.append(path)
        if dead:
            path = f"dlq/date={received_at:%Y-%m-%d}/part-{batch_id}.jsonl"
            self.writer.write(path, ("\n".join(json.dumps(d) for d in dead) + "\n").encode())
            result.files.append(path)

        # 5. commit only after the data is safely written
        self.store.commit([(r["device_id"], r["seq"]) for r in fresh], batch_id)
        if high_water is not None:
            self.store.set_watermark(high_water, start, batch_id)

        result.landed = len(fresh)
        result.dead_lettered = len(dead)
        result.reasons = dict(reasons)
        return result
