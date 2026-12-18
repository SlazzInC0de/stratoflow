"""Packet validation for the streaming path.

Each wire packet is checked independently. A failure returns a reason code so
the packet can go to the dead-letter store instead of failing the batch, the
same quarantine idea as the batch pipeline, applied per event. Nothing in here
may raise on bad input: one hostile packet must never fail a whole batch.
"""

from __future__ import annotations

import json
import math
import re
from datetime import datetime, timezone

# Physically plausible bounds per parameter; anything outside is a sensor fault.
VALID_RANGES = {
    "pm25": (0, 1000),
    "pm10": (0, 2000),
    "no2": (0, 2000),
    "o3": (0, 1000),
    "so2": (0, 2000),
    "co": (0, 50000),
    "temperature": (-40, 60),
    "relativehumidity": (0, 100),
}

REQUIRED_FIELDS = ("event_id", "device_id", "seq", "sensor_type", "value", "event_time", "city", "lat", "lon")
TEXT_FIELDS = ("unit", "location")

# Device ids become Azure Table PartitionKeys, which forbid / \ # ? and control characters.
DEVICE_ID = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
# pandas stores timestamps as int64 nanoseconds (years 1677-2262); keep well inside that.
EARLIEST = datetime(1970, 1, 1, tzinfo=timezone.utc)
LATEST = datetime(2200, 1, 1, tzinfo=timezone.utc)


def _number(x) -> float | None:
    """A finite float from a JSON number, or None. Never raises."""
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return None
    try:
        f = float(x)
    except OverflowError:
        return None
    return f if math.isfinite(f) else None


def validate(raw: str) -> tuple[dict | None, str | None]:
    """Return (clean_record, None) or (None, reason_code)."""
    try:
        body = json.loads(raw)
    except (ValueError, TypeError, RecursionError):  # ValueError covers JSONDecodeError and huge ints
        return None, "invalid_json"
    if not isinstance(body, dict):
        return None, "invalid_json"

    for f in REQUIRED_FIELDS:
        if body.get(f) in (None, ""):
            return None, f"missing_field:{f}"

    if not isinstance(body["device_id"], str) or not DEVICE_ID.match(body["device_id"]):
        return None, "bad_device_id"

    sensor = body["sensor_type"]
    if not isinstance(sensor, str) or sensor not in VALID_RANGES:
        return None, "unknown_sensor_type"

    value = _number(body["value"])
    if value is None:
        return None, "non_numeric_value"
    lo, hi = VALID_RANGES[sensor]
    if not lo <= value <= hi:
        return None, "out_of_range"

    seq = body["seq"]
    if isinstance(seq, bool) or not isinstance(seq, int) or not 1 <= seq < 10**12:
        return None, "bad_seq"

    lat, lon = _number(body["lat"]), _number(body["lon"])
    if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None, "bad_location"

    try:
        event_time = datetime.fromisoformat(body["event_time"])
    except (TypeError, ValueError):
        return None, "bad_event_time"
    if event_time.tzinfo is None or not EARLIEST <= event_time < LATEST:
        return None, "bad_event_time"

    record = {
        "event_id": str(body["event_id"]),
        "device_id": body["device_id"],
        "seq": seq,
        "sensor_type": sensor,
        "value": value,
        "event_time": event_time,
        "city": str(body["city"]),
        "lat": lat,
        "lon": lon,
    }
    for f in TEXT_FIELDS:
        record[f] = str(body.get(f) or "")
    return record, None
