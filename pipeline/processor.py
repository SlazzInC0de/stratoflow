"""Micro-batch stream processor.

For each batch of raw packets (one Event Hubs trigger invocation):

1. Validate every packet; failures go to the dead-letter store with a reason.
2. Drop duplicates: within the batch, and against keys committed by *other*
   batches. Keys this same batch committed on an earlier attempt are kept, so
   a retry rewrites the same rows instead of losing them.
3. Flag late events (event time behind the device's own high-water mark minus
   the allowed lateness) and out-of-order events (seq below the device's
   highest seen).
   Both are judged against the state recorded when the batch first ran, so a
   retry flags the same rows. Late events are still landed, in the partition
   of the day they happened.
4. Write Parquet partitioned by event date and city, with a deterministic file
   name per batch so re-processing overwrites instead of duplicating.
5. Only then commit the dedup keys and move the watermark and per-device
   maxima forward (never back, even with concurrent workers).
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
    """Content hash of a batch; length-prefixed so packet boundaries cannot be confused."""
    h = hashlib.sha256()
    for p in packets:
        data = p.encode("utf-8", "replace")
        h.update(len(data).to_bytes(8, "big"))
        h.update(data)
    return h.hexdigest()[:32]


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
                 allowed_lateness: timedelta = timedelta(minutes=10),
                 max_future: timedelta = timedelta(hours=1)) -> None:
        self.store = store
        self.writer = writer
        self.allowed_lateness = allowed_lateness
        self.max_future = max_future

    def process_batch(self, packets: list[str], batch_id: str | None = None,
                      received_at: datetime | None = None) -> BatchResult:
        batch_id = batch_id or batch_id_for(packets)
        result = BatchResult(batch_id=batch_id, received=len(packets))
        reasons: dict[str, int] = defaultdict(int)

        # 0. the state this batch starts from; a retry reuses the first attempt's context
        devices = set()
        parsed = [validate(raw) for raw in packets]
        for rec, _ in parsed:
            if rec is not None:
                devices.add(rec["device_id"])
        ctx = self.store.get_batch_context(batch_id)
        if ctx is None:
            hw = self.store.get_device_hw(devices)
            ctx = {"received_at": (received_at or datetime.now(timezone.utc)).isoformat(),
                   "device_hw": {d: t.isoformat() for d, t in hw.items()},
                   "max_seq": self.store.get_device_max(devices)}
            self.store.save_batch_context(batch_id, ctx)
            ctx = self.store.get_batch_context(batch_id) or ctx  # another worker may have won the race
        received_at = datetime.fromisoformat(ctx["received_at"])

        # 1. validate; also refuse readings from the future, which would pin the
        #    forward-only watermark ahead and make every later reading "late"
        future_limit = received_at + self.max_future
        records, dead = [], []
        for raw, (rec, reason) in zip(packets, parsed):
            if rec is not None and rec["event_time"] > future_limit:
                rec, reason = None, "future_event_time"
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

        # 3. lateness and ordering, per device, judged against the batch's starting context
        device_hw = {d: datetime.fromisoformat(t) for d, t in ctx.get("device_hw", {}).items()}
        max_seq = {d: int(v) for d, v in ctx["max_seq"].items()}
        for r in fresh:
            d, et = r["device_id"], r["event_time"]
            mark = device_hw.get(d)
            r["is_late"] = bool(mark is not None and et < mark - self.allowed_lateness)
            if mark is None or et > mark:
                device_hw[d] = et
            prev = max_seq.get(d, 0)
            r["is_out_of_order"] = r["seq"] < prev
            max_seq[d] = max(prev, r["seq"])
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

        # 5. commit only after the data is safely written; state only moves forward
        self.store.commit([(r["device_id"], r["seq"]) for r in fresh], batch_id)
        touched = {r["device_id"] for r in fresh}
        self.store.advance_device_max({d: max_seq[d] for d in touched})
        self.store.advance_device_hw({d: device_hw[d] for d in touched})
        if fresh:
            self.store.advance_watermark(max(device_hw[d] for d in touched))  # pipeline-wide, for monitoring

        result.landed = len(fresh)
        result.dead_lettered = len(dead)
        result.reasons = dict(reasons)
        return result
