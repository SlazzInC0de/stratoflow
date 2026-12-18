import json
from collections import Counter
from datetime import date

import pandas as pd
import pytest

from emulator.__main__ import main as cli_main
from emulator.chaos import ChaosConfig, ChaosEngine
from emulator.sources import replay_source, synthetic_source
from pipeline.validation import validate
from scripts.fetch_openaq import day_url, parse_station


def parse_valid(packet: str):
    """What the real pipeline validator accepts; returns the record or None."""
    return validate(packet)[0]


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

    sent, routes = [], []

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

        def create_batch(self, partition_id=None):
            batch = FakeBatch()
            batch.pid = partition_id
            return batch

        def get_partition_ids(self):
            return ["0", "1"]

        def send_batch(self, batch):
            routes.append((getattr(batch, "pid", None), list(batch)))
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
        sink.send(f"p{i}")  # not JSON: no device, any partition
    sink.close()
    assert sent[-1] == "closed"
    assert [p for batch in sent[:-1] for p in batch] == [f"p{i}" for i in range(7)]

    # real packets: every packet of one device lands in the same partition
    sent.clear()
    sink = make_sink("eventhub")
    pkts = [r.to_json() for r in readings(4, 1)]
    for p in pkts:
        sink.send(p)
        sink.send(p)  # retransmit
    sink.close()
    sent_packets = [p for batch in sent[:-1] for p in batch]
    assert sorted(sent_packets) == sorted(pkts * 2)
    partitions_by_device = {}
    for pid, batch in routes[-len(sent) + 1:]:
        for p in batch:
            partitions_by_device.setdefault(json.loads(p)["device_id"], set()).add(pid)
    assert all(len(v) == 1 and None not in v for v in partitions_by_device.values())
    with pytest.raises(ValueError):
        make_sink("kafka")


def test_jsonl_sink_creates_parent_folder(tmp_path):
    from emulator.sinks import make_sink
    sink = make_sink(f"jsonl:{tmp_path}/a/b/stream.jsonl")
    sink.send("x")
    sink.close()
    assert (tmp_path / "a/b/stream.jsonl").read_text() == "x\n"


def test_eventhub_sink_never_resends_after_partial_failure(monkeypatch):
    import sys
    import types

    sent, fail = [], {"on": 2}

    class FakeBatch(list):
        def add(self, event):
            if len(self) >= 2:
                raise ValueError("full")
            self.append(event)

    class FakeClient:
        @classmethod
        def from_connection_string(cls, conn, eventhub_name):
            return cls()

        def create_batch(self, partition_id=None):
            return FakeBatch()

        def get_partition_ids(self):
            return []

        def send_batch(self, batch):
            fail["on"] -= 1
            if fail["on"] == 0:
                raise ConnectionError("network blip")
            sent.extend(batch)

        def close(self):
            pass

    fake = types.ModuleType("azure.eventhub")
    fake.EventHubProducerClient, fake.EventData = FakeClient, str
    monkeypatch.setitem(sys.modules, "azure.eventhub", fake)
    from emulator.sinks import EventHubSink
    sink = EventHubSink("c", "h", max_batch=5)
    for i in range(4):
        sink.send(f"p{i}")
    with pytest.raises(ConnectionError):
        sink.send("p4")       # first sub-batch sent, second fails
    sink.close()               # retries only what was not sent
    assert sent == ["p0", "p1", "p2", "p3", "p4"]


def test_cli_max_readings_zero_and_bad_rate(tmp_path):
    stream, manifest = tmp_path / "s.jsonl", tmp_path / "m.json"
    cli_main(["--devices", "3", "--hours", "1", "--max-readings", "0",
              "--sink", f"jsonl:{stream}", "--manifest", str(manifest)])
    assert json.loads(manifest.read_text())["readings"] == 0
    with pytest.raises(SystemExit):
        cli_main(["--rate", "-5", "--sink", f"jsonl:{stream}"])


def test_synthetic_naive_start_becomes_utc():
    from datetime import datetime
    r = next(synthetic_source(devices=1, hours=1, start=datetime(2026, 1, 1)))
    assert r.event_time.endswith("+00:00")


def test_real_sensor_faults_are_counted_separately(tmp_path):
    from pipeline.local import run as local_run
    from pipeline.reconcile import reconcile
    rows = []
    for hour, value in enumerate([80.0, -12.0, 1050.0, 95.0]):  # two real sensor faults
        rows.append({"location_id": 1, "sensors_id": 1, "location": "Noida", "datetime": f"2025-11-01T0{hour}:00:00+05:30",
                     "lat": 28.6, "lon": 77.3, "parameter": "pm25", "units": "ug/m3", "value": value, "city": "Noida"})
    src = tmp_path / "s.csv"
    pd.DataFrame(rows).to_csv(src, index=False)
    engine = ChaosEngine(ChaosConfig(duplicate_rate=1.0))  # every packet sent twice
    stream = tmp_path / "stream.jsonl"
    stream.write_text("\n".join(engine.run(replay_source([src]))) + "\n")
    m = engine.manifest.to_dict()
    assert m["source_faults"] == {"out_of_range": 2} and m["source_fault_packets"] == 4
    assert (m["expected_valid_unique"], m["expected_dead_letters"]) == (2, 4)
    local_run(str(stream), str(tmp_path / "lake"))
    assert reconcile(tmp_path / "lake", m)["passed"]
