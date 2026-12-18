"""Packet validation for the streaming path.

Each wire packet is checked independently. A failure returns a reason code so
the packet can go to the dead-letter store instead of failing the batch, the
same quarantine idea as the batch pipeline, applied per event.
"""

from __future__ import annotations

import json
import math
from datetime import datetime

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

REQUIRED_FIELDS = ("event_id", "device_id", "seq", "sensor_type", "value", "event_time", "city")
TEXT_FIELDS = ("unit", "location")
FLOAT_FIELDS = ("lat", "lon")


def validate(raw: str) -> tuple[dict | None, str | None]:
    """Return (clean_record, None) or (None, reason_code)."""
    try:
        body = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None, "invalid_json"
    if not isinstance(body, dict):
        return None, "invalid_json"

    for f in REQUIRED_FIELDS:
        if body.get(f) in (None, ""):
            return None, f"missing_field:{f}"

    sensor = body["sensor_type"]
    if sensor not in VALID_RANGES:
        return None, "unknown_sensor_type"

    value = body["value"]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or math.isnan(value):
        return None, "non_numeric_value"
    lo, hi = VALID_RANGES[sensor]
    if not lo <= value <= hi:
        return None, "out_of_range"

    if not isinstance(body["seq"], int) or body["seq"] < 1:
        return None, "bad_seq"
    try:
        event_time = datetime.fromisoformat(body["event_time"])
    except (TypeError, ValueError):
        return None, "bad_event_time"
    if event_time.tzinfo is None:
        return None, "bad_event_time"

    record = {
        "event_id": str(body["event_id"]),
        "device_id": str(body["device_id"]),
        "seq": body["seq"],
        "sensor_type": sensor,
        "value": float(value),
        "event_time": event_time,
        "city": str(body["city"]),
    }
    for f in TEXT_FIELDS:
        record[f] = str(body.get(f) or "")
    for f in FLOAT_FIELDS:
        try:
            record[f] = float(body.get(f))
        except (TypeError, ValueError):
            record[f] = math.nan
    return record, None
