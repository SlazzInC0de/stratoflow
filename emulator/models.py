"""Event model shared by the emulator and (later) the streaming pipeline."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, asdict
from datetime import datetime, timezone

# Units per OpenAQ parameter; also the canonical sensor types for the fleet.
PARAMETER_UNITS = {
    "pm25": "ug/m3",
    "pm10": "ug/m3",
    "no2": "ug/m3",
    "o3": "ug/m3",
    "so2": "ug/m3",
    "co": "ug/m3",
    "temperature": "c",
    "relativehumidity": "%",
}


@dataclass(frozen=True)
class Reading:
    """One sensor reading as a device would send it.

    `event_id` is derived from (device_id, seq), so a retransmitted packet
    carries the same id as the original. That is what lets the pipeline
    deduplicate, and what lets the manifest count true duplicates.
    """

    device_id: str
    seq: int
    sensor_type: str
    value: float
    unit: str
    location: str
    city: str
    lat: float
    lon: float
    event_time: str  # ISO-8601 UTC, when the reading was taken

    @property
    def event_id(self) -> str:
        raw = f"{self.device_id}:{self.seq}".encode()
        return hashlib.sha256(raw).hexdigest()[:32]  # 128 bits: no collisions at fleet scale

    def to_payload(self, sent_time: datetime | None = None) -> dict:
        body = asdict(self)
        body["event_id"] = self.event_id
        body["sent_time"] = (sent_time or datetime.now(timezone.utc)).isoformat()
        return body

    def to_json(self, sent_time: datetime | None = None) -> str:
        return json.dumps(self.to_payload(sent_time), separators=(",", ":"))
