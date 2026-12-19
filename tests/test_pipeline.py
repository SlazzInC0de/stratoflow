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
    res = proc.process_batch([reading(2, minutes=0).to_json()])  # same device, a day behind
    assert res.late == 1 and "date=2026-01-01" in res.files[0]


def test_lateness_is_per_device_so_slow_partitions_are_not_flagged(proc):
    # a fast partition moves device d1 far ahead; d2 in a slower partition is on time for itself
    proc.process_batch([reading(i, device="d1", minutes=60 * i).to_json() for i in range(1, 6)])
    res = proc.process_batch([reading(1, device="d2", minutes=5).to_json(),
                              reading(2, device="d2", minutes=10).to_json()])
    assert res.late == 0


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
    assert compact(lake)["partitions"] == 0  # default cutoff: the only (newest) day is still open
    rep = compact(lake, before="9999-12-31")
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


class Ctx:
    """Stand-in for func.Context with a retry_context."""

    def __init__(self, retry_count, max_retry_count=5):
        self.retry_context = type("R", (), {"retry_count": retry_count, "max_retry_count": max_retry_count})()


class Event:
    def __init__(self, body):
        self._b = body.encode()

    def get_body(self):
        return self._b


def test_failing_batch_is_retried_then_parked(tmp_path, monkeypatch):
    def boom():
        raise RuntimeError("table throttled")

    monkeypatch.setattr(fa, "get_processor", boom)
    monkeypatch.setattr(fa, "BlobWriter", lambda conn, container: LocalWriter(tmp_path))
    monkeypatch.setenv("AzureWebJobsStorage", "UseDevelopmentStorage=true")
    batch = [Event(reading(1).to_json()), Event(reading(2).to_json())]
    with pytest.raises(RuntimeError):  # an early attempt: raise so the runtime retries, nothing parked
        HANDLERS["stratoflow_stream"](batch, None, Ctx(0))
    assert not (tmp_path / "failed_batches").exists()
    with pytest.raises(RuntimeError):  # last attempt: park the raw batch, then raise
        HANDLERS["stratoflow_stream"](batch, None, Ctx(fa.MAX_RETRIES))
    parked = list((tmp_path / "failed_batches").rglob("*.jsonl"))
    assert len(parked) == 1 and len(parked[0].read_text().splitlines()) == 2

    # the parked batch is recovered by the normal replay tool
    out = replay(tmp_path)
    assert out["recovered"] == 2 and len(lake_df(tmp_path)) == 2


def test_signalr_failure_does_not_fail_the_batch(tmp_path, monkeypatch):
    proc = StreamProcessor(MemoryStore(), LocalWriter(tmp_path))
    monkeypatch.setattr(fa, "get_processor", lambda: proc)

    class BrokenOut:
        def set(self, v):
            raise RuntimeError("SignalR quota exceeded")

    HANDLERS["stratoflow_stream"]([Event(reading(1).to_json())], BrokenOut(), Ctx(0))
    assert len(lake_df(tmp_path)) == 1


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
    HANDLERS["stratoflow_stream"]([Event(reading(1).to_json()), Event(reading(1).to_json()), Event("x")], out,
                                  Ctx(0))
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
    from azure.core.exceptions import ResourceExistsError, ResourceModifiedError, ResourceNotFoundError
    from pipeline.state import TableStore

    class Entity(dict):
        def __init__(self, d, etag):
            super().__init__(d)
            self.metadata = {"etag": etag}

    class FakeTable:
        def __init__(self):
            self.rows, self.tx, self.version, self.conflict_once = {}, [], 0, False

        def _key(self, e):
            return (e["PartitionKey"], e["RowKey"])

        def query_entities(self, query, parameters, select):
            pk, lo, hi = parameters["pk"], parameters["lo"], parameters["hi"]
            return [e for (p, r), e in self.rows.items() if p == pk and lo <= r <= hi]

        def create_entity(self, e):
            if self._key(e) in self.rows:
                raise ResourceExistsError("exists")
            self.version += 1
            self.rows[self._key(e)] = Entity(e, self.version)

        def submit_transaction(self, ops):
            assert len(ops) <= 100
            if any(self._key(e) in self.rows for _, e in ops):
                raise tables.TableTransactionError(message="conflict")
            self.tx.append(len(ops))
            for _, e in ops:
                self.create_entity(e)

        def get_entity(self, pk, rk):
            if (pk, rk) not in self.rows:
                raise ResourceNotFoundError("nope")
            e = self.rows[(pk, rk)]
            return Entity(dict(e), e.metadata["etag"])

        def update_entity(self, e, mode, etag, match_condition):
            if self.conflict_once:  # simulate another worker writing in between
                self.conflict_once = False
                raise ResourceModifiedError("etag mismatch")
            assert self.rows[self._key(e)].metadata["etag"] == etag
            self.version += 1
            self.rows[self._key(e)] = Entity(dict(e), self.version)

    table = FakeTable()

    class FakeService:
        @classmethod
        def from_connection_string(cls, conn):
            return cls()

        def create_table_if_not_exists(self, name):
            return table

    monkeypatch.setattr(tables, "TableServiceClient", FakeService)
    store = TableStore("conn")

    # dedup keys: batched inserts, first owner wins on conflict
    store.commit([("d1", s) for s in range(1, 251)] + [("d2", 7)], "b1")
    assert table.tx == [100, 100, 50, 1]
    store.commit([("d1", 5), ("d1", 900)], "b2")
    assert store.lookup([("d1", 5), ("d1", 900), ("d1", 300), ("d3", 1)]) == {("d1", 5): "b1", ("d1", 900): "b2"}

    # watermark only moves forward, retrying through an ETag conflict
    assert store.get_watermark() is None
    store.advance_watermark(T0)
    table.conflict_once = True
    store.advance_watermark(T0 + timedelta(hours=1))
    store.advance_watermark(T0)  # older value from a slower worker: ignored
    assert store.get_watermark() == T0 + timedelta(hours=1)

    # device max: forward only; the ~max row never shows up as a dedup key
    store.advance_device_max({"d1": 10, "d2": 3})
    store.advance_device_max({"d1": 4})
    assert store.get_device_max(["d1", "d2", "d9"]) == {"d1": 10, "d2": 3}
    assert store.lookup([("d1", 10)]) == {("d1", 10): "b1"}  # the "~max" row is not a seq row
    assert all(rk.isdigit() or rk == "~max" for (pk, rk) in table.rows if pk == "d1")

    # batch context: first writer wins
    assert store.get_batch_context("x") is None
    store.save_batch_context("x", {"watermark": None, "max_seq": {}, "received_at": "2026-01-01T00:00:00+00:00"})
    store.save_batch_context("x", {"watermark": "changed", "max_seq": {}, "received_at": ""})
    assert store.get_batch_context("x")["watermark"] is None


def test_retry_after_other_batches_flags_the_same_rows(tmp_path):
    """A redelivered batch must land byte-identical flags even if other batches ran in between."""
    store = MemoryStore()
    proc = StreamProcessor(store, LocalWriter(tmp_path), allowed_lateness=timedelta(minutes=10))
    proc.process_batch([reading(1, minutes=60).to_json()])
    a = [reading(1, device="d2", minutes=40).to_json(), reading(3, device="d1", minutes=30).to_json()]
    first = proc.process_batch(a)
    proc.process_batch([reading(9, device="d2", minutes=500).to_json()])   # moves state far ahead
    proc.process_batch([])                                                  # an empty batch too
    again = proc.process_batch(a)
    assert (first.late, first.out_of_order, first.landed) == (again.late, again.out_of_order, again.landed)
    assert len(lake_df(tmp_path)) == 4


def test_watermark_never_moves_back():
    s = MemoryStore()
    s.advance_watermark(T0 + timedelta(hours=2))
    s.advance_watermark(T0)
    assert s.get_watermark() == T0 + timedelta(hours=2)
    s.advance_device_max({"a": 5})
    s.advance_device_max({"a": 2})
    assert s.get_device_max(["a"]) == {"a": 5}


@pytest.mark.parametrize("patch,reason", [
    ({"sensor_type": ["pm25"]}, "unknown_sensor_type"),
    ({"sensor_type": {"x": 1}}, "unknown_sensor_type"),
    ({"value": 10**400}, "non_numeric_value"),
    ({"seq": True}, "bad_seq"),
    ({"lat": 999}, "bad_location"),
    ({"lon": 10**400}, "bad_location"),
    ({"lat": "north"}, "bad_location"),
    ({"device_id": "a/b"}, "bad_device_id"),
    ({"device_id": 42}, "bad_device_id"),
    ({"event_time": "2400-01-01T00:00:00+00:00"}, "bad_event_time"),
])
def test_hostile_packets_are_dead_lettered_not_raised(patch, reason):
    raw = json.dumps({**reading().to_payload(), **patch})
    assert validate(raw) == (None, reason)


def test_hostile_packets_do_not_fail_the_batch(proc):
    bad = [json.dumps({**reading(i).to_payload(), "sensor_type": ["x"]}) for i in range(1, 4)]
    res = proc.process_batch(bad + [reading(9).to_json()])
    assert (res.landed, res.dead_lettered) == (1, 3)


def test_batch_id_is_boundary_safe():
    assert batch_id_for(["a\nb"]) != batch_id_for(["a", "b"])
    assert len(batch_id_for(["x"])) == 32


def test_local_runner_guards(tmp_path):
    stream = tmp_path / "s.jsonl"
    stream.write_text(reading().to_json() + "\n")
    with pytest.raises(ValueError):
        local_run(str(stream), str(tmp_path / "lake"), batch_size=0)
    with pytest.raises(ValueError):
        local_run(str(stream), str(tmp_path))  # output folder would contain (and delete) the input
    assert stream.exists()


def test_compaction_crash_leaves_duplicates_not_gaps(tmp_path, monkeypatch):
    import pipeline.compact as cp
    proc = StreamProcessor(MemoryStore(), LocalWriter(tmp_path))
    proc.process_batch([reading(1).to_json()])
    proc.process_batch([reading(2).to_json()])
    real_unlink = cp.Path.unlink
    calls = {"n": 0}

    def flaky_unlink(self, *a, **k):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("power cut")
        return real_unlink(self, *a, **k)

    monkeypatch.setattr(cp.Path, "unlink", flaky_unlink)
    with pytest.raises(OSError):
        compact(tmp_path, before="9999-12-31")
    df = lake_df(tmp_path)
    assert set(df["seq"]) == {1, 2}  # nothing lost
    monkeypatch.setattr(cp.Path, "unlink", real_unlink)
    compact(tmp_path, before="9999-12-31")
    assert len(lake_df(tmp_path)) == 2 and lake_df(tmp_path)["event_id"].is_unique


def test_dlq_replay_keeps_files_when_processing_fails(tmp_path, monkeypatch):
    import pipeline.replay_dlq as rd
    proc = StreamProcessor(MemoryStore(), LocalWriter(tmp_path))
    proc.process_batch(["{broken"])

    def boom(*a, **k):
        raise RuntimeError("storage down")

    monkeypatch.setattr(rd.StreamProcessor, "process_batch", boom)
    with pytest.raises(RuntimeError):
        replay(tmp_path)
    assert list((tmp_path / "dlq").rglob("*.jsonl")) and not (tmp_path / "dlq_archive").exists()


def test_dlq_replay_flags_old_rows_late(tmp_path):
    proc = StreamProcessor(MemoryStore(), LocalWriter(tmp_path))
    fixable = json.dumps({**reading(1, minutes=0).to_payload(), "sensor_type": "pm2.5_raw"})
    proc.process_batch([reading(5, minutes=600).to_json(), fixable])  # same device, 10 h apart
    replay(tmp_path, {"pm2.5_raw": "pm25"})
    df = lake_df(tmp_path)
    assert df.loc[df["seq"] == 1, "is_late"].item()


def test_giant_integer_literal_is_dead_lettered():
    raw = '{"value": ' + "9" * 5000 + "}"
    assert validate(raw) == (None, "invalid_json")


def test_future_readings_cannot_pin_the_watermark(proc):
    res = proc.process_batch([reading(1, minutes=10 * 365 * 24 * 60).to_json()],
                             received_at=T0)
    assert (res.landed, res.reasons) == (0, {"future_event_time": 1})
    assert proc.store.get_watermark() is None


def test_fetch_keeps_existing_file_when_downloads_fail(tmp_path, monkeypatch):
    import scripts.fetch_openaq as fo
    old = tmp_path / "station_7.csv"
    old.write_text("keep me")

    def fail(*a, **k):
        raise fo.FetchFailed("network down")

    monkeypatch.setattr(fo, "fetch_day", fail)
    fo.main(["--station", "7:Delhi", "--start", "2025-11-01", "--days", "2", "--out", str(tmp_path)])
    assert old.read_text() == "keep me"
    monkeypatch.setattr(fo, "fetch_day", lambda *a, **k: None)  # confirmed: no data in range
    fo.main(["--station", "7:Delhi", "--start", "2025-11-01", "--days", "2", "--out", str(tmp_path)])
    assert not old.exists()


class StaleStore(MemoryStore):
    """Answers the first `stale` lookups as if nothing were committed yet: a worker that
    read the dedup table just before an overlapping worker committed."""

    def __init__(self, inner: MemoryStore, stale: int) -> None:
        super().__init__()
        self.__dict__ = inner.__dict__  # share every key and mark with the other worker
        self._stale = stale

    def lookup(self, keys):
        if self._stale > 0:
            self._stale -= 1
            return {}
        return super().lookup(keys)


def test_overlapping_concurrent_batches_land_each_event_once(tmp_path):
    """Event Hubs moved a partition between workers: both processed sequence 50-100,
    each inside a different batch, and both passed dedup before either committed."""
    shared = MemoryStore()
    stream = [reading(i, minutes=i).to_json() if i % 25 else "{truncated" for i in range(1, 151)]
    ids = [("p0", i) for i in range(1, 151)]

    a = StreamProcessor(shared, LocalWriter(tmp_path), allowed_lateness=timedelta(minutes=10))
    a.process_batch(stream[:100], delivery_ids=ids[:100])
    b = StreamProcessor(StaleStore(shared, stale=2), LocalWriter(tmp_path), allowed_lateness=timedelta(minutes=10))
    res = b.process_batch(stream[49:], delivery_ids=ids[49:])

    df = lake_df(tmp_path)
    assert len(df) == df["seq"].nunique() == 144  # 150 packets, 6 truncated
    dlq = [json.loads(line) for f in (tmp_path / "dlq").rglob("*.jsonl") for line in f.read_text().splitlines()]
    assert len(dlq) == 6
    assert res.duplicates == 51  # overlap 50-100: 48 readings + 3 dead letters that batch A owned


def test_function_passes_partition_and_sequence_as_delivery_ids(tmp_path, monkeypatch):
    import azure.functions as func
    from azure.functions.meta import Datum

    proc = StreamProcessor(MemoryStore(), LocalWriter(tmp_path))
    monkeypatch.setattr(fa, "get_processor", lambda: proc)
    meta = {"PartitionContext": Datum(type="json", value=json.dumps({"PartitionId": "3"}))}
    batch = [func.EventHubEvent(body=b"{broken", sequence_number=7, trigger_metadata=meta)]
    HANDLERS["stratoflow_stream"](batch, None, Ctx(0))
    HANDLERS["stratoflow_stream"](batch, None, Ctx(0))  # same packet delivered again in another batch shape
    assert proc.store.lookup({("~dlq:p3", 7)})
