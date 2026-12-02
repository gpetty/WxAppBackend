"""User-facing `alerts` in the blend API's /forecast and /status responses."""

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from backend.app import blend_main
from backend.app.config import VARIABLES_YAML
from backend.app.config_ndfd import NDFD_VARIABLES_YAML
from backend.app.registry import VariableRegistry
from backend.app.routers import blend_forecast

HOUR0 = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)


class FakeStore:
    is_ready = True
    variable_names = ("temperature",)

    def __init__(self, n_fxx, age_h=1):
        self.available_runs = []
        for k in (0, 12):                       # current run, and one 12 h older
            t = HOUR0 - timedelta(hours=age_h + k)
            self.available_runs.append({
                "cycle_tag": t.strftime("%Y%m%d_%H"),
                "cycle_time": t.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "n_fxx": n_fxx if k == 0 else 99, "slot": k})

    @property
    def current_cycle_tag(self):
        return self.available_runs[0]["cycle_tag"]

    @property
    def current_cycle_time(self):
        return self.available_runs[0]["cycle_time"]


class FakeGFS(FakeStore):
    def get_point(self, lat, lon, tag):
        class P:
            terrain_m = 270.0

            def pressure_on(self, index):
                return np.full(len(index), 980.0)
        return P()


@pytest.fixture
def api(monkeypatch, tmp_path):
    df = pd.DataFrame({"temperature": 50.0, "dewpoint": 40.0, "cape": 0.0, "interpolated": False},
                      index=pd.date_range(HOUR0, periods=24, freq="1h"))
    s = blend_main.app.state
    failing = set()

    def query(**kw):
        if kw["store"] in failing:
            raise RuntimeError("boom")
        return df, kw["lat"], kw["lon"]

    monkeypatch.setattr(blend_forecast, "query_forecast", query)
    grid = np.zeros((2, 2))
    values = {
        "nbm_store": FakeStore(99), "ndfd_store": FakeStore(61), "gfs_store": FakeGFS(93),
        "nbm_lat_grid": grid, "nbm_lon_grid": grid, "ndfd_lat_grid": grid, "ndfd_lon_grid": grid,
        "nbm_registry": VariableRegistry(VARIABLES_YAML),
        "ndfd_registry": VariableRegistry(NDFD_VARIABLES_YAML),
        "nbm_store_dir": tmp_path, "ndfd_store_dir": tmp_path, "last_loaded": None,
    }
    for k, v in values.items():
        monkeypatch.setattr(s, k, v, raising=False)

    class Api:
        state = s
        fail = failing
        client = TestClient(blend_main.app)

        def forecast(self, vars="temperature", extra=""):
            r = self.client.get(f"/forecast?lat=43&lon=-89&vars={vars}{extra}")
            assert r.status_code == 200, r.text
            return r.json()["alerts"]

        def status(self):
            return self.client.get("/status").json()["alerts"]

        def forecast_codes(self, *a, **k):
            return [x["code"] for x in self.forecast(*a, **k)]

        def status_codes(self):
            return [x["code"] for x in self.status()]

    return Api()


def test_healthy_is_an_empty_list(api):
    assert api.forecast("temperature,surface_pressure") == []
    assert api.status() == []


def test_alert_shape(api):
    api.state.nbm_store = FakeStore(86)
    (alert,) = api.forecast()
    assert set(alert) == {"code", "severity", "source", "message"}
    assert (alert["code"], alert["severity"], alert["source"]) == ("nbm_incomplete", "warning", "nbm")
    assert alert["message"]


@pytest.mark.parametrize("source,n_ok,n_bad", [("nbm", 90, 89), ("ndfd", 50, 49)])
def test_incomplete(api, source, n_ok, n_bad):
    setattr(api.state, f"{source}_store", FakeStore(n_ok))
    assert api.forecast_codes() == api.status_codes() == []
    setattr(api.state, f"{source}_store", FakeStore(n_bad))
    assert api.forecast_codes() == api.status_codes() == [f"{source}_incomplete"]


@pytest.mark.parametrize("source,n", [("nbm", 99), ("ndfd", 61)])
def test_stale(api, source, n):
    setattr(api.state, f"{source}_store", FakeStore(n, age_h=7))
    assert api.forecast_codes() == api.status_codes() == [f"{source}_stale"]


@pytest.mark.parametrize("source", ["nbm", "ndfd"])
def test_unavailable_when_not_loaded(api, source):
    setattr(api.state, f"{source}_store", None)
    assert api.forecast_codes() == api.status_codes() == [f"{source}_unavailable"]
    assert api.forecast()[0]["severity"] == "error"


@pytest.mark.parametrize("source", ["nbm", "ndfd"])
def test_unavailable_when_query_fails(api, source):
    api.fail.add(getattr(api.state, f"{source}_store"))
    assert api.forecast_codes() == [f"{source}_unavailable"]


def test_source_the_request_does_not_use_is_not_reported(api):
    api.state.ndfd_store = FakeStore(10)
    assert api.forecast_codes("cape") == []
    assert api.status_codes() == ["ndfd_incomplete"]


def test_gfs_stale_only_when_gfs_requested(api):
    api.state.gfs_store = FakeGFS(93, age_h=17)
    assert api.forecast_codes("surface_pressure") == []
    api.state.gfs_store = FakeGFS(93, age_h=19)
    assert api.forecast_codes("temperature") == []
    (alert,) = api.forecast("temperature,surface_pressure")
    assert (alert["code"], alert["severity"]) == ("gfs_stale", "info")
    assert api.status_codes() == ["gfs_stale"]


def test_gfs_unavailable(api):
    api.state.gfs_store = None
    assert api.forecast_codes("temperature") == []
    assert api.forecast_codes("surface_pressure") == api.status_codes() == ["gfs_unavailable"]


def test_gfs_unavailable_when_lookup_fails(api, monkeypatch):
    def boom(*a):
        raise RuntimeError("boom")
    monkeypatch.setattr(api.state.gfs_store, "get_point", boom)
    assert api.forecast_codes("surface_pressure") == ["gfs_unavailable"]


def test_drift_request_judges_the_old_cycle_and_never_calls_it_stale(api):
    api.state.nbm_store = FakeStore(86)          # only the *current* run is short
    assert api.forecast_codes(extra="&age_hours=12") == []


def test_drift_request_reports_an_incomplete_old_cycle(api):
    api.state.nbm_store.available_runs[1]["n_fxx"] = 40
    assert api.forecast_codes() == []
    assert api.forecast_codes(extra="&age_hours=12") == ["nbm_incomplete"]


def test_several_alerts_are_most_severe_first(api):
    api.state.nbm_store = FakeStore(86, age_h=7)
    api.state.ndfd_store = None
    assert api.forecast_codes() == ["ndfd_unavailable", "nbm_incomplete", "nbm_stale"]


def test_thresholds_match_the_health_monitor():
    from backend.app.routers import alerts
    spec = importlib.util.spec_from_file_location(
        "wxmonitor", Path(__file__).resolve().parent.parent / "scripts" / "wxmonitor.py")
    mon = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mon)
    for source in ("nbm", "ndfd", "gfs"):
        cfg = mon.SERVICE_CONFIGS[source]
        assert alerts.MAX_AGE_H[source] == cfg["max_age_h"]
        assert alerts.MIN_TIME_STEPS.get(source) == cfg["min_time_steps"]
