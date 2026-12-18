"""Where emitted packets go: stdout, a JSONL file, or Azure Event Hubs."""

from __future__ import annotations

import os
import sys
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

    def send(self, packet: str) -> None:
        self._pending.append(packet)
        if len(self._pending) >= self._max_batch:
            self._flush()

    def _flush(self) -> None:
        from azure.eventhub import EventData

        batch = self._client.create_batch()
        for packet in self._pending:
            try:
                batch.add(EventData(packet))
            except ValueError:  # batch full: send it and start a new one
                self._client.send_batch(batch)
                batch = self._client.create_batch()
                batch.add(EventData(packet))
        if len(batch) > 0:
            self._client.send_batch(batch)
        self._pending.clear()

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
