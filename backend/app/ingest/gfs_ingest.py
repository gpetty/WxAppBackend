"""
GFS pressure-only ingest: PRES:surface (3-hourly) + static HGT:surface.

Downloads only the needed GRIB2 messages by byte range (via each file's .idx),
decodes them with eccodes, crops to CONUS and writes the GFS slab ring buffer.

Usage:
    python -m backend.app.ingest.gfs_ingest [--dry-run] [--force] [--workers N] [-v]
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

import numpy as np

from ..config_gfs import (
    GFS_BUCKET, GFS_LAT_RANGE, GFS_LON_RANGE, GFS_LOCK_FILE, GFS_N_RUNS,
    GFS_SLAB_STORE_DIR, GFS_STEPS, GFS_DATA_ROOT,
)
from ..store.gfs_store import GFSStore
from ._common import IngestLock, LockError, cycle_tag_in_ring_buffer, setup_logging

log = logging.getLogger(__name__)

MAX_RETRIES = 3
RETRY_BASE_SEC = 5.0     # backoff: 5 s, 10 s, ...
LAST_STEP = GFS_STEPS[-1]


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------

@dataclass
class IdxEntry:
    msg_no: int
    offset: int
    short:  str
    level:  str


def parse_idx(text: str) -> list[IdxEntry]:
    out = []
    for line in text.splitlines():
        parts = line.strip().split(":")
        if len(parts) < 5:
            continue
        out.append(IdxEntry(int(parts[0]), int(parts[1]), parts[3], parts[4]))
    return out


def field_byte_range(entries: list[IdxEntry], short: str, level: str) -> tuple[int, Optional[int]]:
    """(start, end_inclusive) of the message; end is None for the last message."""
    for k, e in enumerate(entries):
        if e.short == short and e.level == level:
            end = entries[k + 1].offset - 1 if k + 1 < len(entries) else None
            return e.offset, end
    raise KeyError(f"{short}:{level} not in idx")


def crop_to_conus(values: np.ndarray, lats: np.ndarray, lons: np.ndarray):
    """Crop to the configured box; return (values, lat ascending, lon 0–360 ascending)."""
    lats = np.asarray(lats, dtype=np.float64)
    lons = np.asarray(lons, dtype=np.float64) % 360.0
    ri = np.where((lats >= GFS_LAT_RANGE[0]) & (lats <= GFS_LAT_RANGE[1]))[0]
    ci = np.where((lons >= GFS_LON_RANGE[0]) & (lons <= GFS_LON_RANGE[1]))[0]
    ri = ri[np.argsort(lats[ri])]
    ci = ci[np.argsort(lons[ci])]
    return np.asarray(values)[np.ix_(ri, ci)], lats[ri], lons[ci]


def decode_field(grib_bytes: bytes):
    """Decode one GRIB2 message → (values (nlat, nlon), lats 1-D, lons 1-D), file scan order."""
    import eccodes
    gid = eccodes.codes_new_from_message(grib_bytes)
    try:
        ni = eccodes.codes_get(gid, "Ni")
        nj = eccodes.codes_get(gid, "Nj")
        vals = eccodes.codes_get_values(gid).reshape(nj, ni)
        lats = eccodes.codes_get_array(gid, "distinctLatitudes")
        lons = eccodes.codes_get_array(gid, "distinctLongitudes")
        if eccodes.codes_get(gid, "jScansPositively") == 0 and lats[0] < lats[-1]:
            lats = lats[::-1]          # make lats match data row order (north→south)
        return vals.astype(np.float32), np.asarray(lats), np.asarray(lons)
    finally:
        eccodes.codes_release(gid)


def _key(cycle: datetime, step: int, suffix: str = "") -> str:
    return (f"{GFS_BUCKET}/gfs.{cycle:%Y%m%d}/{cycle:%H}/atmos/"
            f"gfs.t{cycle:%H}z.pgrb2.0p25.f{step:03d}{suffix}")


def latest_complete_cycle(fs, now: datetime) -> Optional[datetime]:
    """
    Newest of the last 6 cycles for which every needed step's .idx exists.

    GFS files are posted out of order, so the final step existing does not imply
    the earlier ones do; the whole step list is checked from one directory listing.
    """
    base = now.replace(hour=now.hour // 6 * 6, minute=0, second=0, microsecond=0)
    for k in range(6):
        c = base - timedelta(hours=6 * k)
        try:
            names = {x.rsplit("/", 1)[-1] for x in fs.ls(_key(c, 0).rsplit("/", 1)[0])}
        except FileNotFoundError:
            continue
        if all(f"gfs.t{c:%H}z.pgrb2.0p25.f{s:03d}.idx" in names for s in GFS_STEPS):
            return c
    return None


# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------

def _fetch_field(fs, cycle: datetime, step: int, short: str, level: str) -> bytes:
    last: Optional[Exception] = None
    for attempt in range(MAX_RETRIES):
        if attempt:
            time.sleep(RETRY_BASE_SEC * 2 ** (attempt - 1))
        try:
            with fs.open(_key(cycle, step, ".idx"), "rb") as f:
                entries = parse_idx(f.read().decode())
        except Exception as exc:       # noqa: BLE001 — network/S3 errors are transient
            last = exc
            log.warning(f"f{step:03d} idx: attempt {attempt + 1} failed: {exc}")
            continue
        try:
            start, end = field_byte_range(entries, short, level)
        except KeyError as exc:        # field absent from the file: retrying won't help
            raise RuntimeError(f"{short}:{level} missing from f{step:03d} idx") from exc
        try:
            stop = (end + 1) if end is not None else None
            return fs.cat_file(_key(cycle, step), start=start, end=stop)
        except Exception as exc:       # noqa: BLE001
            last = exc
            log.warning(f"f{step:03d} {short}: attempt {attempt + 1} failed: {exc}")
    raise RuntimeError(f"Could not fetch {short} f{step:03d}: {last}")


def run_gfs_ingestion(workers: int = 6, force: bool = False, dry_run: bool = False) -> Optional[str]:
    """Ingest the newest complete GFS cycle. Returns the committed cycle tag or None."""
    import s3fs
    GFS_DATA_ROOT.mkdir(parents=True, exist_ok=True)
    with IngestLock(GFS_LOCK_FILE, service_name="GFS ingestion"):
        fs = s3fs.S3FileSystem(anon=True)
        cycle = latest_complete_cycle(fs, datetime.utcnow())
        if cycle is None:
            log.error("No complete GFS cycle found on S3.")
            return None
        tag = f"{cycle:%Y%m%d_%H}"
        log.info(f"Newest complete GFS cycle: {tag}")
        if dry_run:
            return None
        if not force and cycle_tag_in_ring_buffer(tag, GFS_SLAB_STORE_DIR):
            log.info(f"Cycle {tag} already in ring buffer — nothing to do.")
            return None

        # Terrain (static) from f000, which also defines the grid
        t_vals, t_lat, t_lon = crop_to_conus(*decode_field(
            _fetch_field(fs, cycle, 0, "HGT", "surface")))

        if (GFS_SLAB_STORE_DIR / "metadata.json").exists():
            store = GFSStore.open(GFS_SLAB_STORE_DIR)
        else:
            store = GFSStore.init(GFS_SLAB_STORE_DIR, t_lat, t_lon, GFS_N_RUNS, len(GFS_STEPS))
        shape = (store.meta["idim"], store.meta["jdim"])
        if t_vals.shape != shape:
            raise RuntimeError(f"GFS grid {t_vals.shape} != store grid {shape}")
        terrain_path = GFS_SLAB_STORE_DIR / "terrain.npy"
        if not terrain_path.exists() or not np.allclose(np.load(terrain_path), t_vals):
            store.write_terrain(t_vals)

        def one(step: int) -> tuple[int, np.ndarray]:
            vals, lat, lon = crop_to_conus(*decode_field(
                _fetch_field(fs, cycle, step, "PRES", "surface")))
            return step, vals / 100.0          # Pa → hPa

        slot = store.begin_run(tag)
        with ThreadPoolExecutor(max_workers=workers) as ex:
            for k, (step, hpa) in enumerate(ex.map(one, GFS_STEPS)):
                store.write_slab(slot, k, hpa)
        valid = [(cycle + timedelta(hours=s)).strftime("%Y-%m-%dT%H:%M:%SZ") for s in GFS_STEPS]
        store.commit_run(slot, tag, cycle.strftime("%Y-%m-%dT%H:%M:%SZ"), valid)
        log.info(f"GFS cycle {tag} committed to slot {slot}")
        return tag


def main() -> None:
    ap = argparse.ArgumentParser(prog="python -m backend.app.ingest.gfs_ingest",
                                 description="Ingest GFS surface pressure + terrain.")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    setup_logging(a.verbose)
    try:
        run_gfs_ingestion(workers=a.workers, force=a.force, dry_run=a.dry_run)
    except (LockError, RuntimeError) as e:
        log.error(str(e))
        sys.exit(1)
    except KeyboardInterrupt:
        sys.exit(130)


if __name__ == "__main__":
    main()
