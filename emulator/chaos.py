"""Fault injection with a ground-truth manifest.

The engine turns a clean, ordered stream of readings into the kind of stream a
real IoT fleet produces: retransmitted duplicates, out-of-order packets, late
arrivals, corrupt payloads and devices that drop off the network and flush a
backlog when they reconnect.

Every fault is counted in `manifest`, so after a run you know exactly what the
pipeline *should* have produced (e.g. `expected_valid_unique`) and can check
it against what it actually produced. Real data brings faults of its own
(negative PM2.5, humidity above 100%); those are counted separately as
`source_faults`, judged by the pipeline's own validation rules.

Delays are measured in packets rather than wall-clock seconds, which keeps runs
deterministic and testable; at a send rate of R packets/s a delay of N packets
is N/R seconds. Dropouts are measured in the device's own readings, so they
behave the same whatever the fleet size.
"""

from __future__ import annotations

import heapq
import json
import random
from collections import Counter
from dataclasses import dataclass, field, asdict
from typing import Iterable, Iterator

from emulator.models import Reading
from pipeline.validation import validate

MALFORMED_KINDS = ("missing_field", "non_numeric_value", "truncated_json", "unknown_sensor_type")


@dataclass
class ChaosConfig:
    duplicate_rate: float = 0.0      # chance a packet is retransmitted
    reorder_rate: float = 0.0        # chance a packet is held back 1..reorder_window packets
    reorder_window: int = 5
    late_rate: float = 0.0           # chance a packet is held back late_min..late_max packets
    late_min: int = 50
    late_max: int = 500
    malformed_rate: float = 0.0      # chance a packet is corrupted (reading is lost)
    dropout_rate: float = 0.0        # chance per reading that its device goes offline
    dropout_length: int = 20         # readings a device buffers while offline, then flushes as a burst
    seed: int = 42

    def __post_init__(self) -> None:
        for name in ("duplicate_rate", "reorder_rate", "late_rate", "malformed_rate", "dropout_rate"):
            v = getattr(self, name)
            if not 0.0 <= v <= 1.0:
                raise ValueError(f"{name} must be between 0 and 1, got {v}")
        if self.late_min > self.late_max or self.late_min < 1:
            raise ValueError("need 1 <= late_min <= late_max")
        if self.reorder_window < 1 or self.dropout_length < 1:
            raise ValueError("reorder_window and dropout_length must be >= 1")

    @classmethod
    def parse(cls, spec: str | None) -> "ChaosConfig":
        """Build from a CLI string like 'dup=0.02,late=0.05,malformed=0.01'."""
        aliases = {"dup": "duplicate_rate", "reorder": "reorder_rate", "late": "late_rate",
                   "malformed": "malformed_rate", "dropout": "dropout_rate"}
        kwargs: dict = {}
        for part in filter(None, (spec or "").split(",")):
            key, _, raw = part.partition("=")
            key = aliases.get(key.strip(), key.strip())
            if key not in cls.__dataclass_fields__:
                raise ValueError(f"Unknown chaos option: {key}")
            ftype = cls.__dataclass_fields__[key].type
            kwargs[key] = int(raw) if ftype == "int" else float(raw)
        return cls(**kwargs)


@dataclass
class Manifest:
    readings: int = 0                 # unique readings produced by the source
    packets: int = 0                  # packets actually emitted (incl. duplicates)
    duplicates: int = 0               # extra copies emitted
    reordered: int = 0
    late: int = 0
    malformed: Counter = field(default_factory=Counter)
    dropouts: int = 0                 # offline episodes
    backlog_flushed: int = 0          # readings delivered in reconnect bursts
    # readings the *source* got wrong (real sensor faults, e.g. negative PM2.5),
    # by the pipeline's own reason code; not injected by the emulator
    source_faults: Counter = field(default_factory=Counter)
    source_fault_packets: int = 0     # packets carrying them, retransmits included

    @property
    def malformed_total(self) -> int:
        return sum(self.malformed.values())

    @property
    def source_faults_total(self) -> int:
        return sum(self.source_faults.values())

    @property
    def expected_valid_unique(self) -> int:
        """Rows a correct pipeline should land after dedup and quarantine."""
        return self.readings - self.malformed_total - self.source_faults_total

    @property
    def expected_dead_letters(self) -> int:
        """Packets a correct pipeline should dead-letter: every corrupted packet
        plus every copy of a reading the sensor itself got wrong."""
        return self.malformed_total + self.source_fault_packets

    def to_dict(self) -> dict:
        d = asdict(self)
        d["malformed"] = dict(self.malformed)
        d["malformed_total"] = self.malformed_total
        d["source_faults"] = dict(self.source_faults)
        d["source_faults_total"] = self.source_faults_total
        d["expected_valid_unique"] = self.expected_valid_unique
        d["expected_dead_letters"] = self.expected_dead_letters
        return d


class ChaosEngine:
    def __init__(self, config: ChaosConfig | None = None) -> None:
        self.config = config or ChaosConfig()
        self.rng = random.Random(self.config.seed)
        self.manifest = Manifest()
        self._clock = 0                       # packets processed so far
        self._tiebreak = 0
        self._held: list[tuple[int, int, str]] = []          # (release_at, tiebreak, packet)
        self._offline: dict[str, list] = {}   # device -> [readings buffered, packets]

    # -- helpers ---------------------------------------------------------
    def _hold(self, packet: str, delay: int) -> None:
        self._tiebreak += 1
        heapq.heappush(self._held, (self._clock + delay, self._tiebreak, packet))

    def _corrupt(self, reading: Reading) -> str:
        kind = self.rng.choice(MALFORMED_KINDS)
        self.manifest.malformed[kind] += 1
        payload = reading.to_payload()
        if kind == "missing_field":
            payload.pop(self.rng.choice(["device_id", "value", "event_time"]))
        elif kind == "non_numeric_value":
            payload["value"] = self.rng.choice(["ERR", "NaN?", ""])
        elif kind == "unknown_sensor_type":
            payload["sensor_type"] = "pm2.5_raw"
        text = json.dumps(payload, separators=(",", ":"))
        if kind == "truncated_json":
            text = text[: self.rng.randint(5, len(text) - 5)]
        return text

    def _release_due(self) -> Iterator[str]:
        while self._held and self._held[0][0] <= self._clock:
            yield heapq.heappop(self._held)[2]

    def _reconnect(self, device: str) -> list[str]:
        readings, backlog = self._offline.pop(device)
        self.manifest.backlog_flushed += readings
        return backlog

    def _emit(self, packets: Iterable[str]) -> Iterator[str]:
        for p in packets:
            self.manifest.packets += 1
            yield p

    # -- main ------------------------------------------------------------
    def run(self, readings: Iterable[Reading]) -> Iterator[str]:
        """Yield wire packets (JSON strings) for a stream of readings."""
        c, rng = self.config, self.rng
        for reading in readings:
            self.manifest.readings += 1

            if rng.random() < c.malformed_rate:
                packets = [self._corrupt(reading)]
            else:
                packets = [reading.to_json()]
                if rng.random() < c.duplicate_rate:
                    packets.append(packets[0])
                    self.manifest.duplicates += 1
                _, reason = validate(packets[0])  # the pipeline's own rules
                if reason is not None:
                    self.manifest.source_faults[reason] += 1
                    self.manifest.source_fault_packets += len(packets)

            device = reading.device_id
            if device not in self._offline and rng.random() < c.dropout_rate:
                self._offline[device] = [0, []]
                self.manifest.dropouts += 1

            self._clock += len(packets)  # delays are measured in packets generated
            if device in self._offline:
                state = self._offline[device]
                state[0] += 1
                state[1].extend(packets)
                if state[0] >= c.dropout_length:
                    yield from self._emit(self._reconnect(device))
            else:
                for p in packets:
                    roll = rng.random()
                    if roll < c.late_rate:
                        self.manifest.late += 1
                        self._hold(p, rng.randint(c.late_min, c.late_max))
                    elif roll < c.late_rate + c.reorder_rate:
                        self.manifest.reordered += 1
                        self._hold(p, rng.randint(1, c.reorder_window))
                    else:
                        yield from self._emit([p])

            yield from self._emit(self._release_due())

        # Stream ended: deliver everything still held or buffered.
        self._clock = float("inf")
        yield from self._emit(self._release_due())
        for device in list(self._offline):
            yield from self._emit(self._reconnect(device))
