"""Shared pipeline state: dedup keys, the event-time watermark, per-device
sequence high-water marks, and a per-batch context for deterministic retries.

Dedup key is (device_id, seq): a device's sequence number identifies a reading
uniquely, and retransmits reuse it. Each committed key keeps the batch that
committed it first, so a retried batch keeps its own rows (and overwrites its
own files) instead of treating them as duplicates.

Lateness is judged per device: a reading is late when it is older than that
device's own event-time high-water mark minus the allowed lateness. A single
global watermark does not work with partitioned streams, because partitions
are consumed at different speeds and a fast one would make every reading in a
slow one look late. All marks only ever move forward, so two workers on
different Event Hubs partitions cannot drag them back. Each batch records the
state it started from (its context) before it writes anything; a retry of that
batch reads the same context and so flags exactly the same rows late or out of
order, whatever other batches did in between.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime
from typing import Iterable, Protocol

Key = tuple[str, int]


class StateStore(Protocol):
    def lookup(self, keys: Iterable[Key]) -> dict[Key, str]: ...
    def commit(self, keys: Iterable[Key], batch_id: str) -> None: ...
    def get_watermark(self) -> datetime | None: ...
    def advance_watermark(self, value: datetime) -> None: ...
    def get_device_max(self, devices: Iterable[str]) -> dict[str, int]: ...
    def advance_device_max(self, maxima: dict[str, int]) -> None: ...
    def get_device_hw(self, devices: Iterable[str]) -> dict[str, datetime]: ...
    def advance_device_hw(self, marks: dict[str, datetime]) -> None: ...
    def get_batch_context(self, batch_id: str) -> dict | None: ...
    def save_batch_context(self, batch_id: str, context: dict) -> None: ...


class MemoryStore:
    """For local runs and tests."""

    def __init__(self) -> None:
        self._keys: dict[Key, str] = {}
        self._watermark: datetime | None = None
        self._max: dict[str, int] = {}
        self._hw: dict[str, datetime] = {}
        self._contexts: dict[str, str] = {}

    def lookup(self, keys):
        return {k: self._keys[k] for k in keys if k in self._keys}

    def commit(self, keys, batch_id):
        for k in keys:
            self._keys.setdefault(k, batch_id)

    def get_watermark(self):
        return self._watermark

    def advance_watermark(self, value):
        if self._watermark is None or value > self._watermark:
            self._watermark = value

    def get_device_max(self, devices):
        return {d: self._max[d] for d in devices if d in self._max}

    def advance_device_max(self, maxima):
        for d, s in maxima.items():
            if s > self._max.get(d, 0):
                self._max[d] = s

    def get_device_hw(self, devices):
        return {d: self._hw[d] for d in devices if d in self._hw}

    def advance_device_hw(self, marks):
        for d, t in marks.items():
            if d not in self._hw or t > self._hw[d]:
                self._hw[d] = t

    def get_batch_context(self, batch_id):
        ctx = self._contexts.get(batch_id)
        return json.loads(ctx) if ctx is not None else None

    def save_batch_context(self, batch_id, context):
        self._contexts.setdefault(batch_id, json.dumps(context))

    def __len__(self) -> int:
        return len(self._keys)


class TableStore:
    """Azure Table Storage.

    - dedup keys: PartitionKey = device_id, RowKey = zero-padded seq, `batch` = first owner
    - device max: PartitionKey = device_id, RowKey = "~max" (sorts after every seq row)
    - device event-time high-water mark: PartitionKey = device_id, RowKey = "~hw"
    - watermark:  PartitionKey = "__meta__", RowKey = "watermark"
    - contexts:   PartitionKey = "__batch__", RowKey = batch_id

    Forward-only updates use ETag optimistic concurrency, so concurrent workers
    retry instead of overwriting each other.
    """

    META_PK, META_RK, MAX_RK, HW_RK, BATCH_PK = "__meta__", "watermark", "~max", "~hw", "__batch__"

    def __init__(self, connection_string: str, table_name: str = "dedup") -> None:
        from azure.data.tables import TableServiceClient

        service = TableServiceClient.from_connection_string(connection_string)
        self._table = service.create_table_if_not_exists(table_name)

    @staticmethod
    def _rk(seq: int) -> str:
        return f"{seq:012d}"

    @staticmethod
    def _group(keys) -> dict[str, list[int]]:
        by_device: dict[str, list[int]] = defaultdict(list)
        for device, seq in keys:
            by_device[device].append(seq)
        return by_device

    def lookup(self, keys):
        found: dict[Key, str] = {}
        for device, seqs in self._group(keys).items():
            query = "PartitionKey eq @pk and RowKey ge @lo and RowKey le @hi"
            params = {"pk": device, "lo": self._rk(min(seqs)), "hi": self._rk(max(seqs))}
            wanted = set(seqs)
            for e in self._table.query_entities(query, parameters=params, select=["RowKey", "batch"]):
                if e["RowKey"].isdigit() and int(e["RowKey"]) in wanted:
                    found[(device, int(e["RowKey"]))] = e["batch"]
        return found

    def commit(self, keys, batch_id):
        """Insert-only: a key committed by another batch keeps its first owner."""
        from azure.core.exceptions import ResourceExistsError
        from azure.data.tables import TableTransactionError

        for device, seqs in self._group(keys).items():
            for i in range(0, len(seqs), 100):  # Table API transaction limit
                rows = [{"PartitionKey": device, "RowKey": self._rk(s), "batch": batch_id}
                        for s in seqs[i:i + 100]]
                try:
                    self._table.submit_transaction([("create", r) for r in rows])
                except (TableTransactionError, ResourceExistsError):
                    # some keys already exist (a retry or a race): insert the rest one by one
                    for r in rows:
                        try:
                            self._table.create_entity(r)
                        except ResourceExistsError:
                            pass

    def _advance(self, pk: str, rk: str, field: str, value, newer) -> None:
        from azure.core import MatchConditions
        from azure.core.exceptions import ResourceExistsError, ResourceModifiedError, ResourceNotFoundError
        from azure.data.tables import UpdateMode

        for _ in range(8):
            try:
                e = self._table.get_entity(pk, rk)
            except ResourceNotFoundError:
                try:
                    self._table.create_entity({"PartitionKey": pk, "RowKey": rk, field: value})
                    return
                except ResourceExistsError:
                    continue
            if not newer(value, e[field]):
                return
            e[field] = value
            try:
                self._table.update_entity(e, mode=UpdateMode.REPLACE, etag=e.metadata["etag"],
                                          match_condition=MatchConditions.IfNotModified)
                return
            except ResourceModifiedError:
                continue
        raise RuntimeError(f"could not advance {pk}/{rk} after repeated conflicts")

    def get_watermark(self):
        from azure.core.exceptions import ResourceNotFoundError

        try:
            return datetime.fromisoformat(self._table.get_entity(self.META_PK, self.META_RK)["value"])
        except ResourceNotFoundError:
            return None

    def advance_watermark(self, value):
        self._advance(self.META_PK, self.META_RK, "value", value.isoformat(),
                      lambda new, old: datetime.fromisoformat(new) > datetime.fromisoformat(old))

    def get_device_max(self, devices):
        from azure.core.exceptions import ResourceNotFoundError

        out = {}
        for d in set(devices):
            try:
                out[d] = int(self._table.get_entity(d, self.MAX_RK)["seq"])
            except ResourceNotFoundError:
                pass
        return out

    def advance_device_max(self, maxima):
        for d, s in maxima.items():
            self._advance(d, self.MAX_RK, "seq", int(s), lambda new, old: new > int(old))

    def get_device_hw(self, devices):
        from azure.core.exceptions import ResourceNotFoundError

        out = {}
        for d in set(devices):
            try:
                out[d] = datetime.fromisoformat(self._table.get_entity(d, self.HW_RK)["value"])
            except ResourceNotFoundError:
                pass
        return out

    def advance_device_hw(self, marks):
        for d, t in marks.items():
            self._advance(d, self.HW_RK, "value", t.isoformat(),
                          lambda new, old: datetime.fromisoformat(new) > datetime.fromisoformat(old))

    def get_batch_context(self, batch_id):
        from azure.core.exceptions import ResourceNotFoundError

        try:
            return json.loads(self._table.get_entity(self.BATCH_PK, batch_id)["context"])
        except ResourceNotFoundError:
            return None

    def save_batch_context(self, batch_id, context):
        from azure.core.exceptions import ResourceExistsError

        try:  # first writer wins, so every retry sees the same context
            self._table.create_entity({"PartitionKey": self.BATCH_PK, "RowKey": batch_id,
                                       "context": json.dumps(context)})
        except ResourceExistsError:
            pass
