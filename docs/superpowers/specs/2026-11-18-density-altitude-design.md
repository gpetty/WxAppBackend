# Density altitude forecast variable (GFS pressure source) — design

Date: 2026-11-18. Status: approved (with the raw-field amendment in the Blend API section).

## Intent and why

Users want **density altitude** (DA) as a forecast variable for activities such as
aircraft operations, drone flight and hot-weather performance. DA needs pressure,
temperature and humidity. NBM and NDFD provide temperature and dewpoint but **no
pressure of any kind** (verified 2026-11-18: no pressure, SLP or geopotential field
in an NBM core file; NDFD has no pressure element). GFS does, so the only new data
needed is a pressure field.

## Goals

- `density_altitude` (ft) available from the blend API on the same hourly time axis as
  every other variable, out to the NBM horizon (260 h).
- `station_pressure` (hPa) available alongside it, since pilots and the frontend
  may want it directly.
- Works with the existing drift mechanism (`age_hours`).
- Isolated: no change to the NBM or NDFD ingest pipelines.

## Non-goals / anti-goals

- Not a general GFS source. No other GFS variables, no GFS fallback for existing variables.
- No elevation lookup (DEM) on the backend; the frontend supplies field elevation.
- No frontend work in this change.
- Anti-goal: a missing or failed pressure source must never break or slow requests
  that don't ask for DA, and must not turn DA requests into 5xx errors.
- Anti-goal: do not restructure the NBM/NDFD extraction (see CLAUDE.md gotchas).

## Constraints (verified 2026-11-18 against S3)

- Bucket `s3://noaa-gfs-bdp-pds/gfs.YYYYMMDD/HH/atmos/gfs.tHHz.pgrb2.0p25.fNNN`
  with `.idx` files. Fields `PRES:surface` (~0.8 MB) and `HGT:surface` (model terrain)
  are in the standard 0.25° file. Files run to f384.
- GFS cycles 00/06/12/18Z, posted about 4 h late.
- Server conventions apply: naive UTC datetimes for any Herbie use, 0–360 longitude
  on GFS grid (convert from the API's ±180), single gunicorn worker, systemd timers.

## Approaches considered

1. **Pressure-only auxiliary source (chosen).** Fetch just `PRES:surface` by byte
   range (~0.8 MB per step), keep a small ring buffer, compute DA at query time like
   `sun_elevation`. About 1–2 days.
2. **Full GFS peer source** (registry, variable YAML, own API port, like NDFD).
   About 4–5 days and adds nothing DA needs. Only worthwhile if GFS becomes a
   forecast source in its own right (still on the Deferred list).
3. **Standard-atmosphere pressure from elevation only.** Trivial but ignores weather-driven
   pressure changes (±~1,000 ft DA swing between strong high and low); defeats the purpose.

Pressure source choice: **surface pressure + model terrain**, not SLP (user's call;
the frontend knows true field elevation, and SLP would add a reduce-then-restore
step with its own error).

## Design

### Ingest (`backend/app/ingest/gfs_ingest.py`, `config_gfs.py`)
- Every 3-hourly timer mark, find the newest GFS cycle that is complete (its last
  needed file exists on S3); skip if already in the ring buffer. Reuse `IngestLock`,
  `cycle_tag_in_ring_buffer`, `dump_manifest`, `setup_logging` from `_common.py`.
- For each forecast step f000..f276 at 3-hour spacing (93 files), read the `.idx`, then
  download only the `PRES:surface` byte range. For terrain, download `HGT:surface`
  once from f000 per cycle (it is static; written once to the store, refreshed if it
  ever changes).
- Decode with eccodes (as NDFD does), crop to CONUS (lat 20–55N, lon 225–300E,
  ~141×301 points), pack, write slabs.

### Store (`store/gfs_pressure_store.py`)
- Same layout as the other stores: `.npy` slab per (run slot, forecast step), shape
  `(idim, jdim)` int16, pressure in 0.1 hPa. One `terrain.npy` (float32 m), plus
  `lat.npy`/`lon.npy` (1-D, regular grid), `metadata.json`, `ring_state.json`
  (reusing `RingState`, `slab_path`).
- Retain 28 cycles (7 days × 4), about 210 MB total.
- `get_point(lat, lon, cycle_tag) → (pressure_hPa[n_fxx], valid_times, terrain_m)`
  using bilinear interpolation of pressure and terrain on the regular grid (same
  weights for both, so they stay consistent). Out-of-grid raises.
- Data root: `GFS_DATA_DIR`, default alongside the others.

### Computation (`extraction/derived.py`)
Pure functions, unit-tested:
1. Hourly pressure by linear time interpolation of the 3-hourly steps.
2. Hydrostatic adjustment to field elevation `z_f`:
   `p_f = p_gfs · exp(g (z_gfs − z_f) / (Rd · Tv_mean))`, with `Tv` from blended
   2 m temperature and dewpoint, and `Tv_mean` corrected by half a 6.5 K/km
   lapse over `z_f − z_gfs`.
3. Vapor pressure from dewpoint (Magnus), air density
   `ρ = (p − e)/(Rd·T) + e/(Rv·T)`, then DA from the ISA density relation:
   `DA_ft = 145442.16 · (1 − (ρ/1.225)^0.234969)`. Humidity is thereby included
   exactly, not through a correction term.

### Blend API (`routers/blend_forecast.py`)
- New query parameter `elevation_m` (float, optional). My call: metres, to match model
  terrain; outputs in feet and hPa to match the app's existing US units
  (response keys `density_altitude_ft`, `station_pressure_hPa`).
- **Raw GFS fields, no elevation needed (added at approval):** two blend variables
  `surface_pressure` (hPa, GFS `PRES:surface` at the model terrain, hourly) and
  `model_terrain_height` (m, GFS `HGT:surface`; constant over time, returned as a
  parallel array like every other variable). Neither depends on `elevation_m`, so
  the frontend can compute density altitude itself from these plus the blended
  temperature and dewpoint, using its own field elevation. Response keys
  `surface_pressure_hPa`, `model_terrain_height_m`; source label `"gfs"`.
- New derived blend variables `density_altitude` and `station_pressure`, which require
  `elevation_m`. Requesting either adds `temperature` and `dewpoint` to the fetch set
  even if not requested, and they are not included in the response unless asked for.
- **Missing elevation (agreed):** the existing frontend does not send `elevation_m`.
  When it is absent, `density_altitude_ft` and `station_pressure_hPa` are returned as
  all-null arrays ("missing"), and `surface_pressure_hPa` / `model_terrain_height_m`
  are still returned normally if requested.
- Cycle selection for drift: use the newest GFS cycle whose time is ≤ the NBM
  cycle time chosen for the request (so `age_hours` stays consistent).
- Degradation (agreed): if `elevation_m` is missing, GFS store not ready, point outside
  the GFS grid or T/Td unavailable at an hour, the variable is returned as all-null
  (per-hour null where inputs are missing), with a log warning. No 4xx/5xx.
  Source label is `"gfs+derived"`.
- `/variables` and `/status` list the new variables and the GFS store state;
  `app.state` gets a `gfs_store` loaded at startup and reloaded via the same reload
  endpoint pattern.

### Ops
- `systemd/wxgfsingest.service` + `.timer` (3-hourly, `ExecStartPost` reloads blend API),
  `wxmonitor@gfs.timer`. The healthchecks.io UUID is the user's to supply (publish-time
  secret per existing convention).
- Update ARCHITECTURE.md, BACKEND.md, CLAUDE.md status and gotchas, and the
  systemd install notes.

## Testing

- Unit: DA known values (ISA sea level = 0 ft; standard 5,000 ft; hot/humid case against
  a published calculator); hydrostatic adjustment round trip (adjust to `z_gfs` is identity);
  time interpolation; bilinear lookup on a synthetic grid.
- Store: write/read round trip; ring eviction; reload.
- API: blend route with a fake GFS store: elevation present, missing, out-of-grid, store
  not ready; confirm existing variables unchanged.
- Live check on the server: one real ingest, then compare DA at a few stations
  against METAR-derived DA (the METAR archive has `slp_hpa`, temperature, dewpoint).

## Left to the builder

Exact completeness test for a GFS cycle; retry and partial-download handling; slab and
packing details; names of internal helpers; unit-test numerical tolerances.
