import json
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow.dataset as ds
import pytest

import function_app as fa
from emulator.chaos import ChaosConfig, ChaosEngine
from emulator.models import Reading
from emulator.sources import synthetic_source
from pipeline.compact import compact
from pipeline.local import run as local_run
from pipeline.processor import StreamProcessor, batch_id_for, city_slug
from pipeline.reconcile import reconcile
from pipeline.replay_dlq import replay
from pipeline.state import MemoryStore
from pipeline.validation import validate
from pipeline.writers import LocalWriter
from tests.conftest import HANDLERS

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def reading(seq=1, device="d1", minutes=0, value=50.0, city="New Delhi", sensor="pm25"):
    return Reading(device, seq, sensor, value, "ug/m3", "Station", city, 28.6, 77.2,
                   (T0 + timedelta(minutes=minutes)).isoformat())


def lake_df(root):
    return ds.dataset(root / "readings", format="parquet", partitioning="hive").to_table().to_pandas()


@pytest.fixture
def proc(tmp_path):
    return StreamProcessor(MemoryStore(), LocalWriter(tmp_path), allowed_lateness=timedelta(minutes=10))


@pytest.mark.parametrize("raw,reason", [
    ("{bad json", "invalid_json"),
    ("[1,2]", "invalid_json"),
    (json.dumps({**reading().to_payload(), "device_id": None}), "missing_field:device_id"),
    (json.dumps({**reading().to_payload(), "sensor_type": "pm2.5_raw"}), "unknown_sensor_type"),
    (json.dumps({**reading().to_payload(), "value": "ERR"}), "non_numeric_value"),
    (json.dumps({**reading().to_payload(), "value": True}), "non_numeric_value"),
    (json.dumps({**reading().to_payload(), "value": 5000}), "out_of_range"),
    (json.dumps({**reading().to_payload(), "seq": 0}), "bad_seq"),
    (json.dumps({**reading().to_payload(), "event_time": "yesterday"}), "bad_event_time"),
    (json.dumps({**reading().to_payload(), "event_time": "2026-01-01T00:00:00"}), "bad_event_time"),
])
def test_validation_reason_codes(raw, reason):
    rec, why = validate(raw)
    assert rec is None and why == reason


def test_valid_packet_is_typed():
    rec, why = validate(reading(value=42).to_json())
    assert why is None and rec["value"] == 42.0 and rec["event_time"].tzinfo is not None


def test_batch_lands_partitioned_parquet_and_dead_letters(proc, tmp_path):
    packets = [reading(1).to_json(), reading(2, minutes=5).to_json(), "{oops",
               reading(1, device="d2", city="Bengaluru").to_json()]
    res = proc.process_batch(packets)
    assert (res.landed, res.dead_lettered, res.duplicates) == (3, 1, 0)
    assert any("date=2026-01-01/city=new_delhi/" in f for f in res.files)
    assert any("city=bengaluru" in f for f in res.files)
    df = lake_df(tmp_path)
    assert set(df["city"]) == {"new_delhi", "bengaluru"}
    assert set(df["city_name"]) == {"New Delhi", "Bengaluru"}
    dlq = list((tmp_path / "dlq").rglob("*.jsonl"))[0].read_text().splitlines()
    assert json.loads(dlq[0])["reason"] == "invalid_json"


def test_duplicates_dropped_within_and_across_batches(proc, tmp_path):
    a = reading(1).to_json()
    r1 = proc.process_batch([a, a, reading(2).to_json()])
    r2 = proc.process_batch([a, reading(3).to_json()])
    assert (r1.landed, r1.duplicates, r2.landed, r2.duplicates) == (2, 1, 1, 1)
    assert len(lake_df(tmp_path)) == 3


def test_retry_of_same_batch_is_idempotent(proc, tmp_path):
    batch = [reading(i, minutes=i).to_json() for i in range(1, 6)]
    first = proc.process_batch(batch)
    again = proc.process_batch(batch)
    assert again.landed == first.landed == 5 and again.duplicates == 0
    df = lake_df(tmp_path)
    assert len(df) == 5 and df["event_id"].is_unique


def test_late_and_out_of_order_flags(proc, tmp_path):
    proc.process_batch([reading(1, minutes=0).to_json(), reading(2, minutes=60).to_json()])
    res = proc.process_batch([reading(3, minutes=55).to_json(),        # within lateness
                              reading(4, minutes=30).to_json(),        # 30 min behind -> late
                              reading(1, device="d9", minutes=61).to_json()])
    assert res.late == 1
    late = proc.process_batch([reading(5, minutes=70).to_json(), reading(4, device="d1", minutes=1).to_json()])
    assert late.out_of_order == 0  # seq 4 already landed -> duplicate, not out of order
    oo = proc.process_batch([reading(10, device="d5", minutes=80).to_json(),
                             reading(7, device="d5", minutes=80).to_json()])
    assert oo.out_of_order == 1
    df = lake_df(tmp_path)
    assert df.loc[df["seq"] == 4, "is_late"].item()


def test_late_event_lands_in_its_own_day_partition(proc, tmp_path):
    proc.process_batch([reading(1, minutes=24 * 60).to_json()])
    res = proc.process_batch([reading(2, device="d2", minutes=0).to_json()])
    assert res.late == 1 and "date=2026-01-01" in res.files[0]


def test_helpers():
    assert city_slug("Navi Mumbai (CBD)") == "navi_mumbai_cbd"
    assert city_slug("!!!") == "unknown"
    assert batch_id_for(["a", "b"]) == batch_id_for(["a", "b"]) != batch_id_for(["b", "a"])


def make_stream(tmp_path, chaos):
    engine = ChaosEngine(ChaosConfig(**chaos))
    path = tmp_path / "stream.jsonl"
    path.write_text("\n".join(engine.run(synthetic_source(devices=30, hours=12))) + "\n")
    return path, engine.manifest.to_dict()


def test_end_to_end_chaos_with_retries_reconciles(tmp_path):
    stream, manifest = make_stream(tmp_path, dict(duplicate_rate=0.05, reorder_rate=0.05, late_rate=0.03,
                                                  malformed_rate=0.02, dropout_rate=0.002))
    lake = tmp_path / "lake"
    totals = local_run(str(stream), str(lake), batch_size=97, retry_rate=0.3, seed=1)
    assert totals["retried_batches"] > 0
    report = reconcile(lake, manifest)
    assert report["passed"], report
    assert totals["duplicates"] == manifest["duplicates"]


def test_compaction_merges_files_without_losing_rows(tmp_path):
    stream, manifest = make_stream(tmp_path, dict(duplicate_rate=0.05))
    lake = tmp_path / "lake"
    local_run(str(stream), str(lake), batch_size=50)
    rows_before = len(lake_df(lake))
    rep = compact(lake)
    assert rep["files_after"] == rep["partitions"] < rep["files_before"]
    assert len(lake_df(lake)) == rows_before
    assert reconcile(lake, manifest)["passed"]


def test_dlq_replay_recovers_fixable_packets_once(tmp_path):
    proc = StreamProcessor(MemoryStore(), LocalWriter(tmp_path))
    fixable = json.dumps({**reading(2).to_payload(), "sensor_type": "pm2.5_raw"})
    proc.process_batch([reading(1).to_json(), fixable, "{broken"])
    out = replay(tmp_path, {"pm2.5_raw": "pm25"})
    assert (out["recovered"], out["still_failing"]) == (1, 1)
    assert (tmp_path / "dlq_archive").exists()
    assert len(lake_df(tmp_path)) == 2
    again = replay(tmp_path, {"pm2.5_raw": "pm25"})
    assert again["recovered"] == 0 and len(lake_df(tmp_path)) == 2


def test_event_hub_function_processes_and_publishes_stats(tmp_path, monkeypatch):
    proc = StreamProcessor(MemoryStore(), LocalWriter(tmp_path))
    monkeypatch.setattr(fa, "get_processor", lambda: proc)

    class Event:
        def __init__(self, body):
            self._b = body.encode()

        def get_body(self):
            return self._b

    class Out:
        value = None

        def set(self, v):
            self.value = v

    out = Out()
    HANDLERS["stratoflow_stream"]([Event(reading(1).to_json()), Event(reading(1).to_json()), Event("x")], out)
    msg = json.loads(out.value)
    assert msg["target"] == "batch"
    stats = msg["arguments"][0]
    assert (stats["landed"], stats["duplicates"], stats["dead_lettered"]) == (1, 1, 1)
    assert "files" not in stats


def test_negotiate_returns_connection_info():
    resp = HANDLERS["negotiate"](None, '{"url":"https://x","accessToken":"t"}')
    assert json.loads(resp.get_body())["url"] == "https://x"


def test_memory_store_commit_keeps_first_owner():
    s = MemoryStore()
    s.commit([("d", 1)], "a")
    s.commit([("d", 1)], "b")
    assert s.lookup([("d", 1), ("d", 2)]) == {("d", 1): "a"} and len(s) == 1


def test_lake_dataframe_types(proc, tmp_path):
    proc.process_batch([reading(1).to_json()])
    df = lake_df(tmp_path)
    assert pd.api.types.is_datetime64_any_dtype(df["event_time"]) and df["is_late"].dtype == bool


def test_table_store_against_fake_table(monkeypatch):
    import azure.data.tables as tables
    from azure.core.exceptions import ResourceNotFoundError
    from pipeline.state import TableStore

    class FakeTable:
        def __init__(self):
            self.rows, self.tx = {}, []

        def query_entities(self, query, parameters, select):
            pk, lo, hi = parameters["pk"], parameters["lo"], parameters["hi"]
            return [e for (p, r), e in self.rows.items() if p == pk and lo <= r <= hi]

        def submit_transaction(self, ops):
            assert len(ops) <= 100
            self.tx.append(len(ops))
            for _, e in ops:
                self.rows[(e["PartitionKey"], e["RowKey"])] = e

        def upsert_entity(self, e):
            self.rows[(e["PartitionKey"], e["RowKey"])] = e

        def get_entity(self, pk, rk):
            if (pk, rk) not in self.rows:
                raise ResourceNotFoundError("nope")
            return self.rows[(pk, rk)]

    table = FakeTable()

    class FakeService:
        @classmethod
        def from_connection_string(cls, conn):
            return cls()

        def create_table_if_not_exists(self, name):
            return table

    monkeypatch.setattr(tables, "TableServiceClient", FakeService)
    store = TableStore("conn")
    assert store.get_watermark() is None
    store.commit([("d1", s) for s in range(1, 251)] + [("d2", 7)], "b1")
    assert table.tx == [100, 100, 50, 1]
    assert store.lookup([("d1", 5), ("d1", 300), ("d2", 7), ("d3", 1)]) == {("d1", 5): "b1", ("d2", 7): "b1"}
    store.set_watermark(T0, None, "b1")
    assert store.get_watermark() == {"value": T0, "prev": None, "batch": "b1"}
