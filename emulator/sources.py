"""Reading sources: real OpenAQ replay, or a synthetic fallback.

Both yield `Reading` objects in event-time order, one virtual device per
(location, replica). Replicas let a handful of real stations drive a fleet of
thousands for load tests; each replica gets its own device id and a small,
seeded measurement noise so replicas are not byte-identical copies.
"""

from __future__ import annotations

import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Iterator

import pandas as pd

from emulator.models import PARAMETER_UNITS, Reading

# Columns in the OpenAQ public archive (records/csv.gz). `city` is added by
# scripts/fetch_openaq.py; when absent we fall back to the location name.
ARCHIVE_COLUMNS = ["location_id", "location", "datetime", "lat", "lon", "parameter", "value"]


def _load_archive(paths: Iterable[str | Path]) -> pd.DataFrame:
    frames = [pd.read_csv(p) for p in paths]
    if not frames:
        raise ValueError("No replay files given")
    df = pd.concat(frames, ignore_index=True)
    missing = [c for c in ARCHIVE_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Replay data is missing columns: {missing}")
    if "city" not in df.columns:
        df["city"] = df["location"]
    df = df[df["parameter"].isin(PARAMETER_UNITS)]
    df = df.dropna(subset=["value", "datetime"])
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True, format="ISO8601")
    return df.sort_values(["datetime", "location_id", "parameter"], kind="stable")


def replay_source(paths: Iterable[str | Path], replicas: int = 1,
                  noise: float = 0.02, seed: int = 7) -> Iterator[Reading]:
    """Replay real archive rows as a fleet of `replicas` devices per station."""
    if replicas < 1:
        raise ValueError("replicas must be >= 1")
    df = _load_archive(paths)
    rng = random.Random(seed)
    seq: dict[str, int] = {}

    for row in df.itertuples(index=False):
        for r in range(replicas):
            device_id = f"aq-{row.location_id}-{r:04d}"
            seq[device_id] = seq.get(device_id, 0) + 1
            value = float(row.value)
            if r > 0 and noise > 0:
                value *= 1 + rng.uniform(-noise, noise)
            yield Reading(
                device_id=device_id,
                seq=seq[device_id],
                sensor_type=row.parameter,
                value=round(value, 2),
                unit=PARAMETER_UNITS[row.parameter],
                location=str(row.location),
                city=str(row.city),
                lat=float(row.lat),
                lon=float(row.lon),
                event_time=row.datetime.isoformat(),
            )


# Rough per-city PM2.5 baselines (ug/m3) for the synthetic fallback only.
CITIES = {
    "Delhi": (28.61, 77.21, 110),
    "Mumbai": (19.08, 72.88, 45),
    "Bengaluru": (12.97, 77.59, 35),
    "Kolkata": (22.57, 88.36, 70),
    "Chennai": (13.08, 80.27, 30),
    "Lucknow": (26.85, 80.95, 95),
}


def synthetic_source(devices: int = 50, hours: int = 24, interval_min: int = 15,
                     seed: int = 7, start: datetime | None = None) -> Iterator[Reading]:
    """Plausible PM2.5 / PM10 streams with a diurnal cycle. Use when no real data is available."""
    rng = random.Random(seed)
    start = start or datetime(2026, 1, 1, tzinfo=timezone.utc)
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    city_names = list(CITIES)
    fleet = []
    for d in range(devices):
        city = city_names[d % len(city_names)]
        lat, lon, base = CITIES[city]
        fleet.append((f"syn-{d:05d}", city, lat + rng.uniform(-0.1, 0.1),
                      lon + rng.uniform(-0.1, 0.1), base * rng.uniform(0.7, 1.3)))

    seq: dict[str, int] = {}
    steps = hours * 60 // interval_min
    for step in range(steps):
        ts = start + timedelta(minutes=step * interval_min)
        # Morning and late-evening peaks, as seen in Indian urban PM data.
        hour = ts.hour + ts.minute / 60
        cycle = 1 + 0.35 * math.cos((hour - 9) / 24 * 2 * math.pi) \
            + 0.25 * math.cos((hour - 21) / 12 * 2 * math.pi)
        for device_id, city, lat, lon, base in fleet:
            pm25 = max(1.0, base * cycle * rng.gauss(1, 0.08))
            for param, value in (("pm25", pm25), ("pm10", pm25 * rng.uniform(1.6, 2.0))):
                seq[device_id] = seq.get(device_id, 0) + 1
                yield Reading(device_id, seq[device_id], param, round(value, 2),
                              PARAMETER_UNITS[param], f"{city} synthetic", city,
                              round(lat, 4), round(lon, 4), ts.isoformat())
