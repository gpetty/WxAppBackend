import numpy as np
import pandas as pd
import pytest

from backend.app.store.gfs_store import (
    GFSPoint, GFSStore, PointOutsideGridError, select_gfs_cycle_tag,
)

LAT = np.arange(40.0, 44.01, 1.0)          # 5
LON = np.arange(270.0, 272.51, 0.5)        # 6


def field():
    ii, jj = np.meshgrid(np.arange(5), np.arange(6), indexing="ij")
    return (900 + 10 * ii + jj).astype(np.float32)


def vt(cycle, n=3):
    t0 = pd.Timestamp(cycle, tz="UTC")
    return [(t0 + pd.Timedelta(hours=3 * k)).strftime("%Y-%m-%dT%H:%M:%SZ") for k in range(n)]


def commit(store, tag, cycle, n=3, f=None):
    slot = store.begin_run()
    for k in range(n):
        store.write_slab(slot, k, field() if f is None else f)
    store.commit_run(slot, tag, cycle, vt(cycle, n))


@pytest.fixture
def store(tmp_path):
    s = GFSStore.init(tmp_path, LAT, LON, n_runs=2, n_fxx=3)
    s.write_terrain(field() * 0 + np.arange(6, dtype=np.float32))  # terrain = lon index
    commit(s, "20260101_00", "2026-01-01T00:00:00Z")
    return s


def test_roundtrip_and_bilinear(store):
    p = store.get_point(41.0, 271.0)                 # exactly cell (1, 2)
    assert p.pressure_hpa[0] == pytest.approx(900 + 10 + 2, abs=0.1)
    p = store.get_point(41.5, 271.25)                # centre of 4 cells
    expect = np.mean([900 + 10 * i + j for i in (1, 2) for j in (2, 3)])
    assert p.pressure_hpa[0] == pytest.approx(expect, abs=0.1)
    assert p.terrain_m == pytest.approx(2.5, abs=0.01)


def test_negative_longitude(store):
    a = store.get_point(41.0, -88.5)
    b = store.get_point(41.0, 271.5)
    assert a.pressure_hpa[0] == b.pressure_hpa[0]


def test_outside_grid_raises(store):
    with pytest.raises(PointOutsideGridError):
        store.get_point(60.0, 271.0)
    with pytest.raises(PointOutsideGridError):
        store.get_point(41.0, 200.0)


def test_missing_slab_is_nan(tmp_path):
    s = GFSStore.init(tmp_path, LAT, LON, n_runs=2, n_fxx=3)
    s.write_terrain(np.zeros((5, 6), np.float32))
    slot = s.begin_run()
    s.write_slab(slot, 0, field())
    s.write_slab(slot, 2, field())
    s.commit_run(slot, "20260101_00", "2026-01-01T00:00:00Z", vt("2026-01-01T00:00:00Z"))
    p = s.get_point(41.0, 271.0)
    assert np.isnan(p.pressure_hpa[1]) and np.isfinite(p.pressure_hpa[0])


def test_pressure_on_interpolates():
    pt = GFSPoint(np.array([1000, 1003, 1006], np.float32), vt("2026-01-01T00:00:00Z"), 0.0, 0.0, 0.0)
    idx = pd.date_range("2025-12-31T23:00Z", "2026-01-01T07:00Z", freq="1h")
    out = pt.pressure_on(idx)
    assert np.isnan(out[0]) and out[2] == pytest.approx(1001) and np.isnan(out[-1])


def test_pressure_on_nan_neighbour():
    pt = GFSPoint(np.array([1000, np.nan, 1006], np.float32), vt("2026-01-01T00:00:00Z"), 0.0, 0.0, 0.0)
    idx = pd.date_range("2026-01-01T01:00Z", "2026-01-01T05:00Z", freq="1h")
    assert np.isnan(pt.pressure_on(idx)).all()


def test_ring_eviction_and_reload(tmp_path):
    s = GFSStore.init(tmp_path, LAT, LON, n_runs=2, n_fxx=3)
    s.write_terrain(np.zeros((5, 6), np.float32))
    commit(s, "20260101_00", "2026-01-01T00:00:00Z")
    other = GFSStore.open(tmp_path)
    commit(s, "20260101_06", "2026-01-01T06:00:00Z")
    commit(s, "20260101_12", "2026-01-01T12:00:00Z")
    assert [r["cycle_tag"] for r in s.available_runs] == ["20260101_12", "20260101_06"]
    assert other.reload() is True and other.reload() is False
    assert other.current_cycle_tag == "20260101_12"
    with pytest.raises(KeyError):
        other.get_point(41.0, 271.0, "20260101_00")


def test_select_gfs_cycle_tag(tmp_path):
    s = GFSStore.init(tmp_path, LAT, LON, n_runs=4, n_fxx=3)
    s.write_terrain(np.zeros((5, 6), np.float32))
    for h in (6, 12, 18):
        commit(s, f"20260101_{h:02d}", f"2026-01-01T{h:02d}:00:00Z")
    assert select_gfs_cycle_tag(s, pd.Timestamp("2026-01-01T13:00Z")) == "20260101_12"
    assert select_gfs_cycle_tag(s, pd.Timestamp("2026-01-01T03:00Z")) is None


def test_reused_slot_is_unpublished_before_overwrite(tmp_path):
    # A full ring reuses the oldest slot. If the ingest then fails mid-write,
    # that slot must not still be labelled as the old cycle (its files are mixed).
    s = GFSStore.init(tmp_path, LAT, LON, n_runs=1, n_fxx=3)
    s.write_terrain(np.zeros((5, 6), np.float32))
    commit(s, "20260101_00", "2026-01-01T00:00:00Z")
    slot = s.begin_run()                       # reuses slot 0; ingest "fails" here
    s.write_slab(slot, 0, field() + 50)
    other = GFSStore.open(tmp_path)
    assert other.available_runs == []


def test_force_reingest_same_tag_reuses_its_slot(tmp_path):
    s = GFSStore.init(tmp_path, LAT, LON, n_runs=3, n_fxx=3)
    s.write_terrain(np.zeros((5, 6), np.float32))
    commit(s, "20260101_00", "2026-01-01T00:00:00Z")
    commit(s, "20260101_06", "2026-01-01T06:00:00Z")
    slot = s.begin_run("20260101_00")
    for k in range(3):
        s.write_slab(slot, k, field())
    s.commit_run(slot, "20260101_00", "2026-01-01T00:00:00Z", vt("2026-01-01T00:00:00Z"))
    tags = [r["cycle_tag"] for r in GFSStore.open(tmp_path).available_runs]
    assert sorted(tags) == ["20260101_00", "20260101_06"]


def test_concurrent_reload_and_get_point_never_fail(tmp_path):
    import threading
    s = GFSStore.init(tmp_path, LAT, LON, n_runs=2, n_fxx=3)
    s.write_terrain(np.zeros((5, 6), np.float32))
    commit(s, "20260101_00", "2026-01-01T00:00:00Z")
    api = GFSStore.open(tmp_path)
    errors, stop = [], threading.Event()

    def reader():
        while not stop.is_set():
            try:
                p = api.get_point(41.0, 271.0)
                assert np.isfinite(p.pressure_hpa).all()
            except Exception as exc:        # noqa: BLE001
                errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(4)]
    for t in threads:
        t.start()
    for h in range(6, 6 + 6 * 10, 6):
        ts = pd.Timestamp("2026-01-01T00:00Z") + pd.Timedelta(hours=h)
        commit(s, ts.strftime("%Y%m%d_%H"), ts.strftime("%Y-%m-%dT%H:%M:%SZ"))
        api.reload()
    stop.set()
    for t in threads:
        t.join()
    assert errors == []
