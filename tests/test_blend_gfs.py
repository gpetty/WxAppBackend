"""Blend route: GFS-derived variables (surface pressure, terrain, station pressure, density altitude)."""

import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from backend.app import blend_main
from backend.app.config import VARIABLES_YAML
from backend.app.config_ndfd import NDFD_VARIABLES_YAML
from backend.app.extraction.density_altitude import density_altitude_ft
from backend.app.registry import VariableRegistry
from backend.app.routers import blend_forecast
from backend.app.store.gfs_store import GFSStore

START = "2026-01-01T00:00:00Z"
Q = f"/forecast?lat=43.0&lon=-89.0&start={START}&end=2026-01-01T11:00:00Z"


class FakeNBM:
    is_ready = True
    current_cycle_tag = "20260101_12"
    current_cycle_time = "2026-01-01T12:00:00Z"
    available_runs = [
        {"cycle_tag": "20260101_12", "cycle_time": "2026-01-01T12:00:00Z", "n_fxx": 1, "slot": 1},
        {"cycle_tag": "20260101_00", "cycle_time": "2026-01-01T00:00:00Z", "n_fxx": 1, "slot": 0},
    ]
    variable_names = ("temperature", "dewpoint")


def make_df(nan_td_hours=()):
    idx = pd.date_range(START, periods=30, freq="1h", tz="UTC")
    df = pd.DataFrame({"temperature": 80.0, "dewpoint": 60.0, "interpolated": False}, index=idx)
    for h in nan_td_hours:
        df.iloc[h, df.columns.get_loc("dewpoint")] = np.nan
    return df


@pytest.fixture
def client(tmp_path, monkeypatch):
    lat = np.arange(40.0, 46.01, 1.0)
    lon = np.arange(268.0, 274.01, 1.0)
    gfs = GFSStore.init(tmp_path, lat, lon, n_runs=4, n_fxx=10)
    gfs.write_terrain(np.full((len(lat), len(lon)), 270.0, np.float32))
    slot = gfs.begin_run()
    t0 = pd.Timestamp("2026-01-01T00:00Z")
    for k in range(10):
        gfs.write_slab(slot, k, np.full((len(lat), len(lon)), 980.0, np.float32))
    gfs.commit_run(slot, "20260101_00", "2026-01-01T00:00:00Z",
                   [(t0 + pd.Timedelta(hours=3 * k)).strftime("%Y-%m-%dT%H:%M:%SZ") for k in range(10)])

    holder = {"df": make_df()}
    monkeypatch.setattr(blend_forecast, "query_forecast",
                        lambda **kw: (holder["df"], kw["lat"], kw["lon"]))
    s = blend_main.app.state
    s.nbm_store, s.nbm_lat_grid, s.nbm_lon_grid = FakeNBM(), np.zeros((2, 2)), np.zeros((2, 2))
    s.ndfd_store, s.ndfd_lat_grid, s.ndfd_lon_grid = None, None, None
    s.nbm_registry = VariableRegistry(VARIABLES_YAML)
    s.ndfd_registry = VariableRegistry(NDFD_VARIABLES_YAML)
    s.gfs_store = gfs
    c = TestClient(blend_main.app)
    c.holder = holder
    return c


def test_raw_fields_without_elevation(client):
    r = client.get(Q + "&vars=surface_pressure,model_terrain_height").json()
    assert r["surface_pressure_hPa"][:3] == [980.0] * 3
    assert r["model_terrain_height_m"][:3] == [270.0] * 3
    assert r["surface_pressure_hPa_source"][0] == "gfs"
    assert r["gfs_runtime"] == "2026-01-01T00:00:00Z"


def test_da_requires_elevation(client):
    r = client.get(Q + "&vars=density_altitude,station_pressure").json()
    assert set(r["density_altitude_ft"]) == {None}
    assert set(r["station_pressure_hPa"]) == {None}


def test_da_with_elevation(client):
    r = client.get(Q + "&vars=density_altitude,station_pressure&elevation_m=270").json()
    assert r["station_pressure_hPa"][2] == pytest.approx(980.0, abs=0.5)
    want = float(density_altitude_ft(np.array(980.0), np.array(26.667), np.array(15.556)))
    assert r["density_altitude_ft"][2] == pytest.approx(want, abs=2)
    assert r["density_altitude_ft_source"][2] == "gfs+derived"


def test_temperature_dewpoint_not_leaked(client):
    r = client.get(Q + "&vars=density_altitude&elevation_m=270").json()
    assert "temperature_F" not in r and "dewpoint_F" not in r


def test_da_alone_has_time_axis(client):
    r = client.get(Q + "&vars=density_altitude&elevation_m=100")
    assert r.status_code == 200 and r.json()["length"] > 0


def test_outside_grid_nulls(client):
    r = client.get(Q.replace("lat=43.0", "lat=60.0") + "&vars=temperature,surface_pressure").json()
    assert set(r["surface_pressure_hPa"]) == {None}
    assert r["temperature_F"][0] == 80.0


def test_gfs_store_absent(client):
    blend_main.app.state.gfs_store = None
    r = client.get(Q + "&vars=temperature,density_altitude&elevation_m=100")
    assert r.status_code == 200
    j = r.json()
    assert set(j["density_altitude_ft"]) == {None} and j["temperature_F"][0] == 80.0


def test_age_hours_older_than_retained(client):
    # NBM cycle 12Z - 12h = 00Z; GFS only has 00Z... use 24h → no NBM cycle; ensure no 5xx
    r = client.get(Q + "&vars=temperature,surface_pressure&age_hours=12")
    assert r.status_code == 200
    assert r.json()["surface_pressure_hPa"][2] == 980.0           # 00Z GFS ≤ 00Z NBM
    # remove GFS 00Z eligibility: reference earlier than the only GFS cycle
    client.holder["df"] = make_df()
    FakeNBM.available_runs = [
        {"cycle_tag": "20260101_12", "cycle_time": "2026-01-01T12:00:00Z", "n_fxx": 1, "slot": 1},
        {"cycle_tag": "20251231_12", "cycle_time": "2025-12-31T12:00:00Z", "n_fxx": 1, "slot": 0},
    ]
    try:
        r = client.get(Q + "&vars=temperature,surface_pressure&age_hours=24").json()
    finally:
        FakeNBM.available_runs = [
            {"cycle_tag": "20260101_12", "cycle_time": "2026-01-01T12:00:00Z", "n_fxx": 1, "slot": 1},
            {"cycle_tag": "20260101_00", "cycle_time": "2026-01-01T00:00:00Z", "n_fxx": 1, "slot": 0},
        ]
    assert set(r["surface_pressure_hPa"]) == {None} and r["temperature_F"][0] == 80.0


def test_missing_dewpoint_hours_null_only_those(client):
    client.holder["df"] = make_df(nan_td_hours=(3, 4))
    r = client.get(Q + "&vars=density_altitude&elevation_m=270").json()
    da = r["density_altitude_ft"]
    assert da[3] is None and da[4] is None
    assert all(v is not None for i, v in enumerate(da) if i not in (3, 4))


def test_existing_variables_unchanged(client):
    r = client.get(Q + "&vars=temperature").json()
    assert "gfs_runtime" not in r
    assert set(r) >= {"times", "temperature_F", "temperature_F_source", "length"}


def test_variables_catalog_lists_gfs(client):
    v = client.get("/variables").json()["variables"]
    for name in ("surface_pressure", "model_terrain_height", "station_pressure", "density_altitude"):
        assert "gfs" in v[name]["sources"]


def test_status_reports_gfs(client):
    from datetime import datetime, timezone
    s = blend_main.app.state
    s.nbm_store_dir = s.ndfd_store_dir = "x"
    s.last_loaded = datetime.now(tz=timezone.utc)
    j = client.get("/status").json()
    assert j["gfs_ready"] is True and j["gfs_available_cycles"] == ["20260101_00"]


def test_dewpoint_above_temperature_is_clamped(client):
    df = make_df()
    df["dewpoint"] = 90.0            # supersaturated: above the 80 F temperature
    client.holder["df"] = df
    r = client.get(Q + "&vars=density_altitude&elevation_m=270").json()
    want = float(density_altitude_ft(np.array(980.0), np.array(26.667), np.array(26.667)))
    assert r["density_altitude_ft"][2] == pytest.approx(want, abs=2)


def test_reload_survives_gfs_failure(client):
    class Boom:
        current_cycle_time = None
        def reload(self):
            raise ValueError("corrupt ring_state.json")

    class Quiet:
        current_cycle_time = "2026-01-01T12:00:00Z"
        def reload(self):
            return False

    s = blend_main.app.state
    s.nbm_store, s.ndfd_store, s.ndfd_lat_grid = Quiet(), Quiet(), np.zeros((2, 2))
    s.gfs_store = Boom()
    r = client.post("/admin/reload")
    assert r.status_code == 200 and r.json()["gfs_changed"] is False


def test_no_wasted_merges(client, monkeypatch):
    calls = []
    real = blend_forecast._merge_series
    monkeypatch.setattr(blend_forecast, "_merge_series",
                        lambda name, *a, **k: (calls.append(name), real(name, *a, **k))[1])
    client.get(Q + "&vars=surface_pressure")
    assert calls == []                                  # raw field needs no T/Td merge
    client.get(Q + "&vars=density_altitude")            # no elevation_m → nothing derived
    assert calls == []
    client.get(Q + "&vars=temperature,density_altitude&elevation_m=270")
    assert calls.count("temperature") == 1 and calls.count("dewpoint") == 1


def test_every_gfs_rule_carries_its_metadata():
    for name, rule in blend_forecast.BLEND_RULES.items():
        if rule["strategy"] in ("gfs", "gfs_derived"):
            for field in ("units", "response_key", "decimals", "source", "description"):
                assert field in rule, (name, field)
