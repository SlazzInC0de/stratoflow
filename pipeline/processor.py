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
6. Check who owns each key now. When Event Hubs moves a partition between
   workers, two workers can process overlapping events at the same time,
   with different batch boundaries; both pass step 2 before either commits.
   The loser of the insert-only commit removes those rows from its own files,
   so every event lands exactly once. Dead letters are claimed the same way,
   keyed by the packet's delivery id (Event Hubs partition and sequence number).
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


def dlq_key(delivery_id: tuple[str, int]) -> tuple[str, int]:
    """Dedup key for a dead letter. '~' cannot appear in a device id, so no clash."""
    source, position = delivery_id
    return (f"~dlq:{source}", int(position))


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

    def _write(self, fresh: list[dict], dead: list[dict], batch_id: str, received_at: datetime) -> list[str]:
        """Write this batch's files; names are deterministic, so rewriting overwrites."""
        paths = []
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
                paths.append(path)
        if dead:
            path = f"dlq/date={received_at:%Y-%m-%d}/part-{batch_id}.jsonl"
            self.writer.write(path, ("\n".join(json.dumps(d) for d in dead) + "\n").encode())
            paths.append(path)
        return paths

    def process_batch(self, packets: list[str], batch_id: str | None = None,
                      received_at: datetime | None = None,
                      delivery_ids: list[tuple[str, int]] | None = None) -> BatchResult:
        """`delivery_ids`, one (source, position) per packet such as (partition, sequence
        number), lets overlapping deliveries of the same packet dead-letter it only once."""
        batch_id = batch_id or batch_id_for(packets)
        if delivery_ids is not None and len(delivery_ids) != len(packets):
            raise ValueError("delivery_ids must have one entry per packet")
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
        records, dead, dead_keys = [], [], []
        for i, (raw, (rec, reason)) in enumerate(zip(packets, parsed)):
            if rec is not None and rec["event_time"] > future_limit:
                rec, reason = None, "future_event_time"
            if rec is None:
                reasons[reason] += 1
                dead.append({"received_at": received_at.isoformat(), "reason": reason, "raw": raw})
                dead_keys.append(dlq_key(delivery_ids[i]) if delivery_ids is not None else None)
            else:
                records.append(rec)
        # a dead letter another batch already wrote (an overlapping delivery) is skipped
        if any(k is not None for k in dead_keys):
            owned = self.store.lookup({k for k in dead_keys if k is not None})
            keep = [j for j, k in enumerate(dead_keys) if k is None or owned.get(k) in (None, batch_id)]
            dead, dead_keys = [dead[j] for j in keep], [dead_keys[j] for j in keep]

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
        written = self._write(fresh, dead, batch_id, received_at)

        # 5. commit only after the data is safely written
        keys = [(r["device_id"], r["seq"]) for r in fresh]
        claimed_dead = [k for k in dead_keys if k is not None]
        self.store.commit(keys + claimed_dead, batch_id)

        # 6. a concurrent, overlapping batch may have committed some keys first: drop those rows
        if keys or claimed_dead:
            owners = self.store.lookup(set(keys) | set(claimed_dead))
            lost = {k for k in keys + claimed_dead if owners.get(k) != batch_id}
            if lost:
                before = len(fresh) + len(dead)
                fresh = [r for r in fresh if (r["device_id"], r["seq"]) not in lost]
                dead = [d for d, k in zip(dead, dead_keys) if k is None or k not in lost]
                result.duplicates += before - len(fresh) - len(dead)
                rewritten = self._write(fresh, dead, batch_id, received_at)
                for path in set(written) - set(rewritten):
                    self.writer.delete(path)
                written = rewritten
        result.files = list(written)

        # state only moves forward, even with concurrent workers
        touched = {r["device_id"] for r in fresh}
        self.store.advance_device_max({d: max_seq[d] for d in touched})
        self.store.advance_device_hw({d: device_hw[d] for d in touched})
        if fresh:
            self.store.advance_watermark(max(device_hw[d] for d in touched))  # pipeline-wide, for monitoring

        result.landed = len(fresh)
        result.dead_lettered = len(dead)
        result.reasons = dict(reasons)
        return result
