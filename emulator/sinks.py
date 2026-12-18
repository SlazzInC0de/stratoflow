"""Where emitted packets go: stdout, a JSONL file, or Azure Event Hubs."""

from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path
from typing import Protocol


class Sink(Protocol):
    def send(self, packet: str) -> None: ...
    def close(self) -> None: ...


class StdoutSink:
    def send(self, packet: str) -> None:
        sys.stdout.write(packet + "\n")

    def close(self) -> None:
        sys.stdout.flush()


class JsonlSink:
    def __init__(self, path: str) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(path, "w", encoding="utf-8")

    def send(self, packet: str) -> None:
        self._fh.write(packet + "\n")

    def close(self) -> None:
        self._fh.close()


class EventHubSink:
    """Batches packets into Event Hubs. Needs `pip install azure-eventhub`.

    Reads EVENTHUB_CONNECTION_STRING and EVENTHUB_NAME from the environment
    unless passed explicitly, so secrets stay out of shell history.
    """

    def __init__(self, connection_string: str | None = None, eventhub_name: str | None = None,
                 max_batch: int = 500) -> None:
        from azure.eventhub import EventHubProducerClient  # imported lazily

        conn = connection_string or os.environ["EVENTHUB_CONNECTION_STRING"]
        name = eventhub_name or os.environ["EVENTHUB_NAME"]
        self._client = EventHubProducerClient.from_connection_string(conn, eventhub_name=name)
        self._max_batch = max_batch
        self._pending: list[str] = []
        self._partitions: list[str] | None = None

    def send(self, packet: str) -> None:
        self._pending.append(packet)
        if len(self._pending) >= self._max_batch:
            self._flush()

    def _flush(self) -> None:
        """Send pending packets. Acknowledged batches leave `_pending` at once and are
        never resent; a batch whose send raised is retried whole, so delivery is
        at-least-once (the pipeline deduplicates). Packets are routed to a
        partition by device, so all of a device's packets, retransmits included,
        are handled in order by one consumer."""
        from azure.eventhub import EventData

        by_partition: dict = {}
        for packet in self._pending:
            by_partition.setdefault(self._partition_for(packet), []).append(packet)
        for pid, packets in by_partition.items():
            while packets:
                batch = self._client.create_batch(partition_id=pid) if pid is not None else self._client.create_batch()
                count = 0
                for packet in packets:
                    try:
                        batch.add(EventData(packet))
                    except ValueError:  # batch full
                        break
                    count += 1
                if count == 0:
                    raise ValueError("a single packet is larger than the Event Hubs batch limit")
                self._client.send_batch(batch)
                sent = packets[:count]
                del packets[:count]
                for p in sent:  # acknowledged: never resend
                    self._pending.remove(p)

    def _partition_for(self, packet: str):
        """Stable device -> partition mapping; malformed packets go anywhere."""
        if self._partitions is None:
            try:
                self._partitions = list(self._client.get_partition_ids())
            except Exception:  # noqa: BLE001 - fall back to service-side round robin
                self._partitions = []
        if not self._partitions:
            return None
        try:
            device = json.loads(packet).get("device_id")
        except (ValueError, AttributeError):
            return None
        if not isinstance(device, str):
            return None
        h = int.from_bytes(hashlib.sha256(device.encode()).digest()[:4], "big")
        return self._partitions[h % len(self._partitions)]

    def close(self) -> None:
        if self._pending:
            self._flush()
        self._client.close()


def make_sink(spec: str) -> Sink:
    """'stdout', 'jsonl:path/to/file.jsonl' or 'eventhub'."""
    kind, _, arg = spec.partition(":")
    if kind == "stdout":
        return StdoutSink()
    if kind == "jsonl":
        if not arg:
            raise ValueError("jsonl sink needs a path, e.g. jsonl:out/stream.jsonl")
        return JsonlSink(arg)
    if kind == "eventhub":
        return EventHubSink()
    raise ValueError(f"Unknown sink: {spec}")
