"""Dedup and watermark state.

Dedup key is (device_id, seq): a device's sequence number identifies a reading
uniquely, and retransmits reuse it. Each committed key remembers which batch
committed it, so a retried batch keeps its own rows (and overwrites its own
files) instead of treating them as duplicates. That is what makes a retry
safe instead of lossy.

The event-time high-water mark is stored with the value it had before the
last batch and that batch's id, so a retry of the last batch judges lateness
against the same starting point and lands identical rows.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from typing import Iterable, Protocol

Key = tuple[str, int]


class StateStore(Protocol):
    def lookup(self, keys: Iterable[Key]) -> dict[Key, str]: ...
    def commit(self, keys: Iterable[Key], batch_id: str) -> None: ...
    def get_watermark(self) -> dict | None: ...
    def set_watermark(self, value: datetime, prev: datetime | None, batch_id: str) -> None: ...


class MemoryStore:
    """For local runs and tests."""

    def __init__(self) -> None:
        self._keys: dict[Key, str] = {}
        self._watermark: dict | None = None

    def lookup(self, keys):
        return {k: self._keys[k] for k in keys if k in self._keys}

    def commit(self, keys, batch_id):
        for k in keys:
            self._keys.setdefault(k, batch_id)

    def get_watermark(self):
        return self._watermark

    def set_watermark(self, value, prev, batch_id):
        self._watermark = {"value": value, "prev": prev, "batch": batch_id}

    def __len__(self) -> int:
        return len(self._keys)


class TableStore:
    """Azure Table Storage: PartitionKey = device_id, RowKey = zero-padded seq.

    One range query per device per batch for lookups, and upserts in
    100-entity transactions (the Table API limit) for commits.
    """

    META_PK, META_RK = "__meta__", "watermark"

    def __init__(self, connection_string: str, table_name: str = "dedup") -> None:
        from azure.data.tables import TableServiceClient

        service = TableServiceClient.from_connection_string(connection_string)
        self._table = service.create_table_if_not_exists(table_name)

    @staticmethod
    def _rk(seq: int) -> str:
        return f"{seq:012d}"

    def lookup(self, keys):
        by_device: dict[str, list[int]] = defaultdict(list)
        for device, seq in keys:
            by_device[device].append(seq)
        found: dict[Key, str] = {}
        for device, seqs in by_device.items():
            query = "PartitionKey eq @pk and RowKey ge @lo and RowKey le @hi"
            params = {"pk": device, "lo": self._rk(min(seqs)), "hi": self._rk(max(seqs))}
            wanted = set(seqs)
            for e in self._table.query_entities(query, parameters=params, select=["RowKey", "batch"]):
                seq = int(e["RowKey"])
                if seq in wanted:
                    found[(device, seq)] = e["batch"]
        return found

    def commit(self, keys, batch_id):
        by_device: dict[str, list[int]] = defaultdict(list)
        for device, seq in keys:
            by_device[device].append(seq)
        for device, seqs in by_device.items():
            for i in range(0, len(seqs), 100):
                ops = [("upsert", {"PartitionKey": device, "RowKey": self._rk(s), "batch": batch_id})
                       for s in seqs[i:i + 100]]
                self._table.submit_transaction(ops)

    def get_watermark(self):
        from azure.core.exceptions import ResourceNotFoundError

        try:
            e = self._table.get_entity(self.META_PK, self.META_RK)
        except ResourceNotFoundError:
            return None
        prev = e.get("prev")
        return {"value": datetime.fromisoformat(e["value"]),
                "prev": datetime.fromisoformat(prev) if prev else None, "batch": e.get("batch")}

    def set_watermark(self, value, prev, batch_id):
        self._table.upsert_entity({"PartitionKey": self.META_PK, "RowKey": self.META_RK,
                                   "value": value.isoformat(), "prev": prev.isoformat() if prev else "",
                                   "batch": batch_id})
