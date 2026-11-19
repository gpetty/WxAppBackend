"""
GFS pressure-only source configuration.

Only PRES:surface (3-hourly) and static HGT:surface are ingested, to support
density altitude.  Override the data root with GFS_DATA_DIR.
"""

import os
from pathlib import Path

from .config import DATA_ROOT

GFS_BUCKET = "noaa-gfs-bdp-pds"

# f000..f276 every 3 h (93 files): NBM runs to +260 h but the newest GFS cycle may be
# up to ~12 h older than the NBM cycle, so GFS needs ~+272 h to cover the NBM horizon.
GFS_STEPS: tuple[int, ...] = tuple(range(0, 277, 3))

# CONUS crop (lon in 0–360 convention, as on the GFS grid)
GFS_LAT_RANGE: tuple[float, float] = (20.0, 55.0)
GFS_LON_RANGE: tuple[float, float] = (225.0, 300.0)

# 7 days × 4 cycles/day
GFS_N_RUNS: int = int(os.environ.get("GFS_N_RUNS", 28))

GFS_DATA_ROOT: Path = Path(os.environ.get("GFS_DATA_DIR", DATA_ROOT.parent / "gfs"))
GFS_SLAB_STORE_DIR: Path = GFS_DATA_ROOT / "slabs"
GFS_LOCK_FILE: Path = GFS_DATA_ROOT / "ingest.lock"
