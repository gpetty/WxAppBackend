"""
GFSStore — small slab ring buffer of GFS surface pressure on a regular lat/lon grid.

Parallel to NBMStore/NDFDStore but single-variable: each slab is an (idim, jdim)
int16 array of pressure in 0.1 hPa (missing = -32768).  Model terrain (static,
float32 m) is stored once as terrain.npy.  Point queries use bilinear
interpolation of pressure and terrain with the same weights.
"""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

from .ring_state import RingState, RunRecord
from .writer import slab_path

log = logging.getLogger(__name__)

_MISSING = np.int16(-32768)


class PointOutsideGridError(ValueError):
    pass


@dataclass
class GFSPoint:
    pressure_hpa: np.ndarray       # (n_fxx,) float32, NaN where missing
    valid_times:  list[str]        # ISO-8601 UTC, len n_fxx
    terrain_m:    float
    lat:          float
    lon:          float            # as requested, ±180

    def pressure_on(self, index: pd.DatetimeIndex) -> np.ndarray:
        """Linear time interpolation onto *index*; NaN outside range or next to a NaN."""
        t = np.array([pd.Timestamp(v).value for v in self.valid_times], dtype=np.float64)
        idx = index.tz_convert("UTC") if index.tz is not None else index
        x = idx.as_unit("ns").asi8.astype(np.float64)   # unit-safe across pandas versions
        return np.interp(x, t, self.pressure_hpa.astype(np.float64), left=np.nan, right=np.nan)


class GFSStore:

    def __init__(self, store_dir: Path, meta: dict, state: RingState) -> None:
        self._dir = store_dir
        self.meta = meta
        self._state = state
        self._lat = np.load(store_dir / "lat.npy")
        self._lon = np.load(store_dir / "lon.npy")
        self._mmaps: dict[tuple[int, int], Optional[np.ndarray]] = {}
        self._terrain: Optional[np.ndarray] = None
        # reload() runs in the API threadpool alongside get_point(); this lock keeps
        # the run record, mmap cache and terrain consistent within one query.
        self._lock = threading.RLock()

    # ------------------------------------------------------------------ setup
    @classmethod
    def init(cls, store_dir: Path, lat: np.ndarray, lon: np.ndarray,
             n_runs: int, n_fxx: int) -> "GFSStore":
        store_dir.mkdir(parents=True, exist_ok=True)
        np.save(store_dir / "lat.npy", np.asarray(lat, dtype=np.float64))
        np.save(store_dir / "lon.npy", np.asarray(lon, dtype=np.float64))
        meta = {"idim": len(lat), "jdim": len(lon), "n_runs": n_runs,
                "n_fxx": n_fxx, "source": "gfs", "slab_dtype": "int16",
                "packing": "0.1 hPa, missing=-32768"}
        (store_dir / "metadata.json").write_text(json.dumps(meta, indent=2))
        return cls(store_dir, meta, RingState.load(store_dir))

    @classmethod
    def open(cls, store_dir: Path) -> "GFSStore":
        mp = store_dir / "metadata.json"
        if not mp.exists():
            raise FileNotFoundError(f"No GFS store at {store_dir}")
        return cls(store_dir, json.loads(mp.read_text()), RingState.load(store_dir))

    def reload(self) -> bool:
        new = RingState.load(self._dir)
        with self._lock:
            if new.updated == self._state.updated:
                return False
            changed = {r.slot for r in new.runs
                       if (o := self._state.run_by_slot(r.slot)) is None or o.cycle_tag != r.cycle_tag}
            for k in [k for k in self._mmaps if k[0] in changed]:
                del self._mmaps[k]
            self._state = new
            self._terrain = None
        log.info(f"GFSStore reloaded — {len(new.runs)} runs, {len(changed)} slot(s) refreshed")
        return True

    # ------------------------------------------------------------------ write
    def begin_run(self, cycle_tag: Optional[str] = None) -> int:
        """
        Reserve a slot. Re-ingesting a tag already in the ring (--force) reuses that
        tag's slot, so no duplicate record is created and no other cycle is evicted.
        If the slot holds a run, unpublish it first, so a failed ingest can't leave a
        half-overwritten slot labelled as the old cycle.
        """
        state = RingState.load(self._dir)
        existing = state.run_by_tag(cycle_tag) if cycle_tag else None
        slot = existing.slot if existing else state.next_slot(self.meta["n_runs"])
        if state.run_by_slot(slot) is not None:
            state.runs = [r for r in state.runs if r.slot != slot]
            state.save(self._dir)
            self._state = state
        return slot

    def write_slab(self, slot: int, fxx_idx: int, pressure_hpa: np.ndarray) -> None:
        shape = (self.meta["idim"], self.meta["jdim"])
        if pressure_hpa.shape != shape:
            raise ValueError(f"expected shape {shape}, got {pressure_hpa.shape}")
        p = np.asarray(pressure_hpa, dtype=np.float64)
        packed = np.where(np.isfinite(p), np.round(p * 10.0), _MISSING).astype(np.int16)
        dest = slab_path(self._dir, slot, fxx_idx)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.stem + ".tmp.npy")
        np.save(tmp, np.ascontiguousarray(packed))
        tmp.rename(dest)
        self._mmaps.pop((slot, fxx_idx), None)

    def write_terrain(self, terrain_m: np.ndarray) -> None:
        np.save(self._dir / "terrain.npy", np.asarray(terrain_m, dtype=np.float32))
        self._terrain = None

    def commit_run(self, slot: int, cycle_tag: str, cycle_time: str,
                   valid_times: list[str]) -> None:
        state = RingState.load(self._dir)
        state.runs = [r for r in state.runs if r.cycle_tag != cycle_tag]   # never duplicate a tag
        state.add_run(RunRecord(slot=slot, cycle_tag=cycle_tag, cycle_time=cycle_time,
                                n_fxx=len(valid_times), valid_times=valid_times),
                      self.meta["n_runs"])
        state.save(self._dir)
        self._state = state

    # ------------------------------------------------------------------ state
    @property
    def is_ready(self) -> bool:
        return self._state.current_run() is not None and (self._dir / "terrain.npy").exists()

    @property
    def current_cycle_tag(self) -> Optional[str]:
        r = self._state.current_run()
        return r.cycle_tag if r else None

    @property
    def current_cycle_time(self) -> Optional[str]:
        r = self._state.current_run()
        return r.cycle_time if r else None

    @property
    def n_runs_available(self) -> int:
        return len(self._state.runs)

    @property
    def available_runs(self) -> list[dict]:
        return [{"cycle_tag": r.cycle_tag, "cycle_time": r.cycle_time,
                 "n_fxx": r.n_fxx, "slot": r.slot}
                for r in self._state.runs_newest_first()]

    # ------------------------------------------------------------------ query
    def _slab(self, slot: int, k: int) -> Optional[np.ndarray]:
        key = (slot, k)
        if key in self._mmaps:
            return self._mmaps[key]
        p = slab_path(self._dir, slot, k)
        mm = np.load(p, mmap_mode="r") if p.exists() else None
        self._mmaps[key] = mm
        return mm

    def _terrain_arr(self) -> np.ndarray:
        if self._terrain is None:
            self._terrain = np.load(self._dir / "terrain.npy")
        return self._terrain

    def get_point(self, lat: float, lon: float, cycle_tag: Optional[str] = None) -> GFSPoint:
        with self._lock:
            return self._get_point_locked(lat, lon, cycle_tag)

    def _get_point_locked(self, lat: float, lon: float, cycle_tag: Optional[str]) -> GFSPoint:
        lon360 = lon + 360.0 if lon < 0 else lon
        la, lo = self._lat, self._lon
        if not (la[0] <= lat <= la[-1] and lo[0] <= lon360 <= lo[-1]):
            raise PointOutsideGridError(f"({lat}, {lon}) outside GFS grid")

        if cycle_tag is None:
            run = self._state.current_run()
            if run is None:
                raise RuntimeError("GFSStore has no ingested runs yet.")
        else:
            run = self._state.run_by_tag(cycle_tag)
            if run is None:
                raise KeyError(f"Cycle '{cycle_tag}' not in GFS ring buffer.")

        i0 = int(min(max(np.searchsorted(la, lat, side="right") - 1, 0), len(la) - 2))
        j0 = int(min(max(np.searchsorted(lo, lon360, side="right") - 1, 0), len(lo) - 2))
        fy = (lat - la[i0]) / (la[i0 + 1] - la[i0])
        fx = (lon360 - lo[j0]) / (lo[j0 + 1] - lo[j0])
        cells = [((i0 + di, j0 + dj), (fy if di else 1 - fy) * (fx if dj else 1 - fx))
                 for di in (0, 1) for dj in (0, 1)]
        cells = [(c, w) for c, w in cells if w > 1e-12]

        def interp(get) -> float:
            return float(sum(w * get(c) for c, w in cells))

        terr = self._terrain_arr()
        terrain = interp(lambda c: float(terr[c]))

        p = np.full(run.n_fxx, np.nan, dtype=np.float32)
        for k in range(run.n_fxx):
            mm = self._slab(run.slot, k)
            if mm is None:
                continue
            vals = [int(mm[c]) for c, _ in cells]
            if any(v == _MISSING for v in vals):
                continue
            p[k] = sum(w * v for (_, w), v in zip(cells, vals)) / 10.0
        return GFSPoint(pressure_hpa=p, valid_times=list(run.valid_times),
                        terrain_m=terrain, lat=lat, lon=lon)


def select_gfs_cycle_tag(store: GFSStore, reference_time: pd.Timestamp) -> Optional[str]:
    """Newest retained cycle whose time is <= reference_time (UTC), else None."""
    ref = reference_time.tz_convert("UTC") if reference_time.tzinfo else reference_time.tz_localize("UTC")
    best = None
    for r in store.available_runs:
        ct = pd.Timestamp(r["cycle_time"])
        ct = ct.tz_convert("UTC") if ct.tzinfo else ct.tz_localize("UTC")
        if ct <= ref and (best is None or ct > best[0]):
            best = (ct, r["cycle_tag"])
    return best[1] if best else None
