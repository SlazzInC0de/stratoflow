import json
from collections import Counter
from datetime import date

import pandas as pd
import pytest

from emulator.__main__ import main as cli_main
from emulator.chaos import ChaosConfig, ChaosEngine
from emulator.models import PARAMETER_UNITS
from emulator.sources import replay_source, synthetic_source
from scripts.fetch_openaq import day_url, parse_station

REQUIRED = {"event_id", "device_id", "seq", "sensor_type", "value", "event_time"}


def parse_valid(packet: str):
    """Mirror of what the pipeline will accept; returns the payload or None."""
    try:
        body = json.loads(packet)
    except json.JSONDecodeError:
        return None
    if not REQUIRED <= body.keys() or body["sensor_type"] not in PARAMETER_UNITS:
        return None
    if not isinstance(body["value"], (int, float)):
        return None
    return body


def readings(n_devices=20, hours=12):
    return list(synthetic_source(devices=n_devices, hours=hours))


def test_clean_stream_is_lossless_and_ordered():
    src = readings()
    engine = ChaosEngine(ChaosConfig())
    out = list(engine.run(src))
    assert len(out) == len(src) == engine.manifest.packets
    assert [json.loads(p)["event_id"] for p in out] == [r.event_id for r in src]


def test_chaos_counts_match_ground_truth():
    src = readings()
    cfg = ChaosConfig(duplicate_rate=0.05, reorder_rate=0.05, late_rate=0.03,
                      malformed_rate=0.02, dropout_rate=0.002, dropout_length=10)
    engine = ChaosEngine(cfg)
    out = list(engine.run(src))
    m = engine.manifest

    valid = [b for b in map(parse_valid, out) if b is not None]
    ids = Counter(b["event_id"] for b in valid)

    assert m.packets == len(out) == m.readings + m.duplicates
    assert len(out) - len(valid) == m.malformed_total
    assert len(ids) == m.expected_valid_unique          # nothing lost
    assert sum(ids.values()) - len(ids) == m.duplicates  # every extra copy accounted for
    assert m.late > 0 and m.reordered > 0 and m.dropouts > 0 and m.backlog_flushed > 0


def test_late_and_reordered_packets_break_event_order():
    src = readings()
    out = list(ChaosEngine(ChaosConfig(late_rate=0.05, seed=1)).run(src))
    position = {r.event_id: i for i, r in enumerate(src)}
    order = [position[json.loads(p)["event_id"]] for p in out]
    inversions = sum(1 for a, b in zip(order, order[1:]) if b < a)
    assert inversions > 0
    assert sorted(order) == list(range(len(src)))


def test_same_seed_same_stream():
    src = readings(5, 4)
    cfg = dict(duplicate_rate=0.1, late_rate=0.1, malformed_rate=0.1, seed=99)
    a = [json.loads(p).get("event_id") if parse_valid(p) else "bad"
         for p in ChaosEngine(ChaosConfig(**cfg)).run(src)]
    b = [json.loads(p).get("event_id") if parse_valid(p) else "bad"
         for p in ChaosEngine(ChaosConfig(**cfg)).run(src)]
    assert a == b


def test_config_parse_and_validation():
    cfg = ChaosConfig.parse("dup=0.02,late=0.1,late_max=900,malformed=0.01")
    assert (cfg.duplicate_rate, cfg.late_rate, cfg.late_max, cfg.malformed_rate) == (0.02, 0.1, 900, 0.01)
    with pytest.raises(ValueError):
        ChaosConfig.parse("explode=1")
    with pytest.raises(ValueError):
        ChaosConfig(duplicate_rate=1.5)
    with pytest.raises(ValueError):
        ChaosConfig(late_min=10, late_max=5)


@pytest.fixture
def archive_csv(tmp_path):
    rows = []
    for hour in range(3):
        for loc, city in ((101, "Delhi"), (202, "Bengaluru")):
            for param, value in (("pm25", 80.0), ("pm10", 150.0), ("bc", 1.0)):
                rows.append({"location_id": loc, "sensors_id": 1, "location": f"Station {loc}",
                             "datetime": f"2025-11-01T0{hour}:00:00+05:30", "lat": 12.9, "lon": 77.5,
                             "parameter": param, "units": "ug/m3", "value": value, "city": city})
    path = tmp_path / "station.csv"
    pd.DataFrame(rows).to_csv(path, index=False)
    return path


def test_replay_source_builds_fleet_from_real_rows(archive_csv):
    out = list(replay_source([archive_csv], replicas=3))
    # 3 hours x 2 stations x 2 supported params x 3 replicas ("bc" is dropped)
    assert len(out) == 36
    assert len({r.device_id for r in out}) == 6
    assert {r.city for r in out} == {"Delhi", "Bengaluru"}
    times = [r.event_time for r in out]
    assert times == sorted(times)
    for device in {r.device_id for r in out}:
        seqs = [r.seq for r in out if r.device_id == device]
        assert seqs == list(range(1, len(seqs) + 1))
    originals = [r.value for r in out if r.device_id.endswith("-0000")]
    assert set(originals) == {80.0, 150.0}  # replica 0 is the untouched real value


def test_replay_rejects_wrong_columns(tmp_path):
    path = tmp_path / "bad.csv"
    pd.DataFrame({"foo": [1]}).to_csv(path, index=False)
    with pytest.raises(ValueError):
        list(replay_source([path]))


def test_cli_end_to_end(tmp_path, capsys):
    stream, manifest = tmp_path / "s.jsonl", tmp_path / "m.json"
    cli_main(["--source", "synthetic", "--devices", "10", "--hours", "6",
              "--chaos", "dup=0.05,malformed=0.02", "--sink", f"jsonl:{stream}",
              "--manifest", str(manifest)])
    report = json.loads(manifest.read_text())
    lines = stream.read_text().splitlines()
    assert len(lines) == report["packets"] == report["readings"] + report["duplicates"]
    assert report["readings"] == 10 * 6 * 4 * 2  # devices x hours x 15-min steps x params


def test_fetch_helpers():
    assert day_url(2178, date(2025, 3, 7)).endswith(
        "records/csv.gz/locationid=2178/year=2025/month=03/location-2178-20250307.csv.gz")
    assert parse_station("12:Delhi") == (12, "Delhi")
    assert parse_station("12") == (12, "station-12")


def test_dropout_buffers_then_flushes_in_burst():
    src = readings(4, 6)
    engine = ChaosEngine(ChaosConfig(dropout_rate=0.02, dropout_length=8, seed=3))
    out = [json.loads(p) for p in engine.run(src)]
    m = engine.manifest
    assert m.dropouts > 0 and m.backlog_flushed > 0
    assert len(out) == len(src)  # store-and-forward: nothing lost
    # a reconnect burst shows up as a run of one device's readings with old event times
    position = {r.event_id: i for i, r in enumerate(src)}
    order = [position[b["event_id"]] for b in out]
    assert any(b < a for a, b in zip(order, order[1:]))


def test_eventhub_sink_batches_with_sdk_mocked(monkeypatch):
    import sys
    import types

    sent = []

    class FakeBatch(list):
        def add(self, event):
            if len(self) >= 3:
                raise ValueError("batch full")
            self.append(event)

    class FakeClient:
        @classmethod
        def from_connection_string(cls, conn, eventhub_name):
            assert (conn, eventhub_name) == ("Endpoint=sb://x/", "readings")
            return cls()

        def create_batch(self):
            return FakeBatch()

        def send_batch(self, batch):
            sent.append(list(batch))

        def close(self):
            sent.append("closed")

    fake = types.ModuleType("azure.eventhub")
    fake.EventHubProducerClient, fake.EventData = FakeClient, str
    monkeypatch.setitem(sys.modules, "azure.eventhub", fake)
    monkeypatch.setenv("EVENTHUB_CONNECTION_STRING", "Endpoint=sb://x/")
    monkeypatch.setenv("EVENTHUB_NAME", "readings")

    from emulator.sinks import make_sink
    sink = make_sink("eventhub")
    for i in range(7):
        sink.send(f"p{i}")
    sink.close()
    assert sent[-1] == "closed"
    assert [p for batch in sent[:-1] for p in batch] == [f"p{i}" for i in range(7)]
    with pytest.raises(ValueError):
        make_sink("kafka")
