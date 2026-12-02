from datetime import datetime

import pytest
import s3fs

from backend.app.ingest import ingest

CYCLE_20Z = datetime(2026, 12, 1, 20)


def _published_fxx(cycle: datetime) -> list[int]:
    """
    NOAA's sparse core schedule up to f260, as observed on S3 for 111 cycles
    (2026-11-28 to 2026-12-02): hourly to f036, then 3-hourly valid times to
    f189, then 6-hourly valid times.
    """
    h = cycle.hour
    return (list(range(1, 37))
            + [f for f in range(37, 190) if (h + f) % 3 == 0]
            + [f for f in range(190, 261) if (h + f) % 6 == 0])


class UploadingS3(s3fs.S3FileSystem):
    """
    Real s3fs listing/caching code over a fake bucket: only the network call
    (_lsdir's page iterator) is replaced. `fxx` is what is on S3 right now.
    """
    cachable = False
    fxx: list[int] = []

    async def _iterdir(self, bucket, max_items=None, delimiter="/", prefix="", **kw):
        for f in type(self).fxx:
            key = f"{prefix}blend.t20z.core.f{f:03d}.co.grib2"
            yield {"Key": f"{bucket}/{key}", "name": f"{bucket}/{key}",
                   "Size": 1, "size": 1, "type": "file", "StorageClass": "STANDARD"}


@pytest.fixture
def s3(monkeypatch):
    fs = UploadingS3(anon=True)
    monkeypatch.setattr(ingest, "_S3FS", fs)
    return UploadingS3


def test_listing_sees_files_uploaded_after_the_first_listing(s3):
    """2026-12-01: a cached listing hid 13 files for every later poll."""
    s3.fxx = [1, 3]
    assert ingest.list_available_fxx(CYCLE_20Z) == [1, 3]
    s3.fxx = [1, 2, 3]
    assert ingest.list_available_fxx(CYCLE_20Z) == [1, 2, 3]


def test_download_cycle_fetches_files_that_arrive_between_polls(s3, monkeypatch, tmp_path):
    full = _published_fxx(CYCLE_20Z)
    late = {2, 9, 190}
    s3.fxx = [f for f in full if f not in late]

    def upload_rest(_delay):
        s3.fxx = full

    monkeypatch.setattr(ingest.time, "sleep", upload_rest)
    monkeypatch.setattr(ingest, "_download_one", lambda c, f, d: (f, d / f"{f}"))
    files = ingest.download_cycle(CYCLE_20Z, tmp_path)
    assert late <= set(files)


@pytest.mark.parametrize("hour", range(24))
def test_no_wait_for_files_noaa_does_not_publish(hour):
    cycle = datetime(2026, 12, 1, hour)
    expected = ingest.thin_fxx(cycle, list(range(1, 261)))
    assert set(expected) <= set(_published_fxx(cycle))


@pytest.mark.parametrize("hour", range(24))
def test_thinned_cycle_fits_the_slab_store(hour):
    from backend.app.config import SLAB_N_FXX
    cycle = datetime(2026, 12, 1, hour)
    assert len(ingest.thin_fxx(cycle, list(range(1, 261)))) <= SLAB_N_FXX
