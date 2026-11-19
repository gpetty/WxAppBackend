from datetime import datetime

import numpy as np
import pytest

from backend.app.ingest.gfs_ingest import (
    crop_to_conus, field_byte_range, latest_complete_cycle, parse_idx,
)

IDX = """\
1:0:d=2026111818:PRMSL:mean sea level:3 hour fcst:
557:391512168:d=2026111818:MSLET:mean sea level:3 hour fcst:
561:394492914:d=2026111818:PRES:surface:3 hour fcst:
562:395327537:d=2026111818:HGT:surface:3 hour fcst:
581:403651861:d=2026111818:TMP:2 m above ground:3 hour fcst:
"""


def test_parse_idx_and_range():
    e = parse_idx(IDX)
    assert field_byte_range(e, "PRES", "surface") == (394492914, 395327536)
    assert field_byte_range(e, "TMP", "2 m above ground") == (403651861, None)
    with pytest.raises(KeyError):
        field_byte_range(e, "NOPE", "surface")


def test_crop_to_conus():
    lats = np.arange(90, -90.01, -0.25)
    lons = np.arange(0, 360, 0.25)
    vals = (lats[:, None] * 1000 + lons[None, :]).astype(np.float64)
    v, la, lo = crop_to_conus(vals, lats, lons)
    assert v.shape == (141, 301) == (len(la), len(lo))
    assert la[0] == 20 and la[-1] == 55 and lo[0] == 225 and lo[-1] == 300
    assert (np.diff(la) > 0).all()
    i, j = 17, 99
    assert v[i, j] == la[i] * 1000 + lo[j]


class FakeFS:
    def __init__(self, files):
        self.files = files            # {dir: [names]}

    def ls(self, path):
        if path not in self.files:
            raise FileNotFoundError(path)
        return [f"{path}/{n}" for n in self.files[path]]


def _names(hh, skip=None):
    from backend.app.config_gfs import GFS_STEPS
    return [f"gfs.t{hh}z.pgrb2.0p25.f{s:03d}.idx" for s in GFS_STEPS if s != skip]


def test_latest_complete_cycle():
    now = datetime(2026, 11, 18, 18, 30)
    d12 = "noaa-gfs-bdp-pds/gfs.20261118/12/atmos"
    d18 = "noaa-gfs-bdp-pds/gfs.20261118/18/atmos"
    # 18Z is missing f231 even though f261 exists -> incomplete; falls back to 12Z
    fs = FakeFS({d12: _names("12"), d18: _names("18", skip=231)})
    assert latest_complete_cycle(fs, now) == datetime(2026, 11, 18, 12)
    assert latest_complete_cycle(FakeFS({}), now) is None


class _IdxFS:
    """Fake S3: serves IDX for every .idx path, counts calls, optional transient failures."""
    def __init__(self, fail_first=0):
        self.calls, self.fail_first = 0, fail_first

    def open(self, path, mode="rb"):
        import io
        self.calls += 1
        if self.calls <= self.fail_first:
            raise OSError("SlowDown")
        return io.BytesIO(IDX.encode())

    def cat_file(self, path, start=None, end=None):
        return b"grib"


def test_fetch_missing_field_fails_fast(monkeypatch):
    from backend.app.ingest import gfs_ingest
    monkeypatch.setattr(gfs_ingest.time, "sleep", lambda s: None)
    fs = _IdxFS()
    with pytest.raises(RuntimeError):
        gfs_ingest._fetch_field(fs, datetime(2026, 11, 18, 12), 3, "NOPE", "surface")
    assert fs.calls == 1                      # not retried


def test_fetch_retries_transient_errors_with_backoff(monkeypatch):
    from backend.app.ingest import gfs_ingest
    sleeps = []
    monkeypatch.setattr(gfs_ingest.time, "sleep", sleeps.append)
    fs = _IdxFS(fail_first=2)
    assert gfs_ingest._fetch_field(fs, datetime(2026, 11, 18, 12), 3, "PRES", "surface") == b"grib"
    assert len(sleeps) == 2 and sleeps[1] > sleeps[0] > 0
