# Density Altitude (GFS pressure source) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Serve `surface_pressure`, `model_terrain_height`, `station_pressure` and `density_altitude` from the blend API, using a new pressure-only GFS source.

**Architecture:** A small GFS ingest pulls only `PRES:surface` (3-hourly, byte-range from S3) plus static `HGT:surface` into a new ring-buffer store. The blend route looks up the point (bilinear), interpolates to hourly, and computes station pressure and density altitude from the already-merged temperature and dewpoint when `elevation_m` is supplied. NBM/NDFD code is untouched apart from the route.

**Tech Stack:** Python, FastAPI, numpy/pandas, eccodes + s3fs (as NDFD does), pytest, systemd.

**Spec:** [docs/superpowers/specs/2026-11-18-density-altitude-design.md](../specs/2026-11-18-density-altitude-design.md)

## Global Constraints

- Commits only when the user asks (project rule); steps below end in a test run, not a commit. When committing, end the message with `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`.
- Do not modify the NBM/NDFD ingest or extraction code (CLAUDE.md gotchas); single gunicorn worker.
- GFS source: `s3://noaa-gfs-bdp-pds/gfs.YYYYMMDD/HH/atmos/gfs.tHHz.pgrb2.0p25.fNNN` + `.idx`; fields `PRES:surface`, `HGT:surface`; cycles 00/06/12/18Z.
- Steps f000–f276 every 3 h (93 files). Crop lat 20–55 N, lon 225–300 E (0–360).
- Store: int16 pressure in 0.1 hPa (missing = −32768); terrain float32 m; retain 28 cycles. Cycle tag format `%Y%m%d_%H` (as other stores). Data root env var `GFS_DATA_DIR`.
- Response keys exactly: `surface_pressure_hPa`, `model_terrain_height_m`, `station_pressure_hPa`, `density_altitude_ft`, each with `<key>_source` (`"gfs"` or `"gfs+derived"`, `null` where missing); `gfs_runtime` only when a GFS variable is requested.
- Query parameter `elevation_m` (float, optional, metres). Absent → `density_altitude_ft` and `station_pressure_hPa` all null; raw GFS variables still returned. Any GFS failure → nulls + log warning, never 4xx/5xx.
- Density formula: `ρ = (p−e)/(Rd·T) + e/(Rv·T)`; `DA_ft = 145442.16·(1 − (ρ/1.225)^0.234969)`; Rd=287.05, Rv=461.5, g=9.80665; Magnus vapor pressure; half-lapse (6.5 K/km) correction for `Tv_mean`.
- Naive UTC datetimes anywhere Herbie/datetime.utcnow is used; GFS longitudes 0–360 (convert from API ±180).

## Review Focus

- Point outside the cropped GFS grid (e.g. Alaska, lon far west) → null arrays, request still 200.
- Dewpoint missing/NaN or above temperature at some hours → null only for those hours.
- `age_hours` older than any retained GFS cycle, or GFS store empty on a fresh server → nulls, NBM/NDFD data still returned.
- `vars=density_altitude` alone (or `surface_pressure` alone) must still establish a time axis and return 200.
- Elevation far from model terrain (e.g. 3,000 m field vs 200 m terrain; below-sea-level field) → finite, sensible values, no overflow.

## File Structure

| File | Responsibility |
|---|---|
| `backend/app/config_gfs.py` (new) | paths, bucket, step list, crop bounds, retention |
| `backend/app/extraction/density_altitude.py` (new) | pure physics functions |
| `backend/app/store/gfs_store.py` (new) | ring-buffer store + point lookup |
| `backend/app/ingest/gfs_ingest.py` (new) | idx parsing, download, decode, CLI |
| `backend/app/routers/blend_forecast.py`, `blend_variables.py`, `blend_status.py`, `blend_main.py` | API integration |
| `systemd/wxgfsingest.{service,timer}`, `scripts/wxmonitor.py`, docs | ops |
| `tests/test_density_altitude.py`, `test_gfs_store.py`, `test_gfs_ingest.py`, `test_blend_gfs.py` (new) | tests |

---

### Task 1: Config and physics functions

**Files:** Create `backend/app/config_gfs.py`, `backend/app/extraction/density_altitude.py`; Test `tests/test_density_altitude.py`

**Interfaces:**
- Produces (`config_gfs.py`): `GFS_BUCKET="noaa-gfs-bdp-pds"`, `GFS_STEPS: tuple[int,...]` (`range(0,262,3)`), `GFS_LAT_RANGE=(20.0,55.0)`, `GFS_LON_RANGE=(225.0,300.0)`, `GFS_N_RUNS=28`, `GFS_DATA_ROOT: Path` (env `GFS_DATA_DIR`, default `DATA_ROOT.parent / "gfs"`), `GFS_SLAB_STORE_DIR`, `GFS_LOCK_FILE`.
- Produces (`density_altitude.py`), all numpy-vectorised, NaN in → NaN out:
  - `f_to_c(t_f) -> np.ndarray`
  - `vapor_pressure_hpa(td_c) -> np.ndarray`
  - `adjust_pressure_to_elevation(p_gfs_hpa, z_gfs_m, z_field_m, t_c, td_c) -> np.ndarray`
  - `density_altitude_ft(p_hpa, t_c, td_c) -> np.ndarray`

- [ ] **Step 1: Write failing tests** in `tests/test_density_altitude.py`:
  - `test_isa_sea_level_is_zero`: `density_altitude_ft(1013.25, 15.0, -80.0)` within ±5 ft of 0.
  - `test_isa_5000ft`: `density_altitude_ft(843.07, 5.1, -80.0)` within ±25 ft of 5000.
  - `test_hot_day_sea_level`: `(1013.25, 35.0, -80.0)` within ±40 ft of 2275.
  - `test_humidity_raises_da`: at `(1013.25, 35.0)` the result with `td=25` exceeds the `td=-80` result by 300–550 ft.
  - `test_nan_propagates`: NaN in any of p/T/Td gives NaN for that element only (array of 3 with one NaN).
  - `test_adjust_identity`: `z_field == z_gfs` returns `p_gfs` unchanged (allclose).
  - `test_adjust_lower_field_raises_pressure`: `p=900, z_gfs=1000, z_field=900, t=15, td=5` → result − 900 between 9.5 and 12.0 hPa.
  - `test_adjust_extreme_elevations_finite`: `z_field` = −100 and 3000 against `z_gfs=200` give finite values within 400–1100 hPa for p=980 at T=15, Td=5.
  - `test_f_to_c`: `f_to_c(32)==0`, `f_to_c(212)==100`.
  - `test_gfs_steps`: `len(GFS_STEPS)==88`, first 0, last 261.
- [ ] **Step 2:** Run `.venv/bin/python -m pytest tests/test_density_altitude.py -v`. Expected: FAIL (import errors).
- [ ] **Step 3:** Implement both modules. `adjust_pressure_to_elevation` uses `Tv` from `t_c`,`td_c` and `p_gfs` (vapor pressure via `vapor_pressure_hpa`), `Tv_mean = Tv_K − 0.5·0.0065·(z_field − z_gfs)`, `p = p_gfs·exp(g·(z_gfs − z_field)/(Rd·Tv_mean))`.
- [ ] **Step 4:** Re-run the tests. Expected: all PASS. If a numeric tolerance fails, check the formula first and only then widen the tolerance, noting why in the test.

### Task 2: GFS store

**Files:** Create `backend/app/store/gfs_store.py`; Test `tests/test_gfs_store.py`

**Interfaces:**
- Consumes: `RingState`, `RunRecord` from `store/ring_state.py`; `slab_path(store_dir, run_slot, fxx_idx)` from `store/writer.py`.
- Produces:
  - `class PointOutsideGridError(ValueError)`
  - `@dataclass GFSPoint(pressure_hpa: np.ndarray, valid_times: list[str], terrain_m: float, lat: float, lon: float)` with method `pressure_on(index: pd.DatetimeIndex) -> np.ndarray` — linear time interpolation, NaN outside the first/last valid time or where either neighbour is NaN.
  - `class GFSStore` with: `@classmethod init(store_dir, lat: np.ndarray, lon: np.ndarray, n_runs: int, n_fxx: int) -> GFSStore` (lat ascending 1-D, lon 0–360 ascending 1-D; writes `metadata.json`, `lat.npy`, `lon.npy`); `@classmethod open(store_dir)`; `reload() -> bool`; `is_ready`; `current_cycle_tag`; `current_cycle_time`; `available_runs` (list of dicts with `cycle_tag`, `cycle_time`, `n_fxx`, `slot`, newest first); `begin_run() -> int`; `write_slab(slot: int, fxx_idx: int, pressure_hpa: np.ndarray)`; `write_terrain(terrain_m: np.ndarray)`; `commit_run(slot, cycle_tag, cycle_time, valid_times)`; `get_point(lat: float, lon: float, cycle_tag: Optional[str] = None) -> GFSPoint` (lon accepted ±180 or 0–360; raises `PointOutsideGridError` if outside the grid, `KeyError` for an unknown tag, `RuntimeError` if no runs).
  - `select_gfs_cycle_tag(store: GFSStore, reference_time: pd.Timestamp) -> Optional[str]`: newest retained cycle with `cycle_time <= reference_time`; `None` if none.

- [ ] **Step 1: Write failing tests** (5×6 synthetic grid, lat 40–44, lon 270–272.5 step 0.5, 3 steps):
  - `test_roundtrip_and_bilinear`: pressure field `p = 900 + 10*lat_idx + lon_idx` hPa written to all steps; `get_point` at a cell centre returns that value to ±0.1 (int16 0.1 hPa packing); at a point halfway between four cells returns their mean ±0.1; terrain bilinear likewise.
  - `test_negative_longitude`: lon `-88.5` equals lon `271.5`.
  - `test_outside_grid_raises`: lat 60 and lon 200 raise `PointOutsideGridError`.
  - `test_missing_slab_is_nan`: an unwritten step yields NaN in `pressure_hpa`.
  - `test_pressure_on_interpolates`: valid_times at 00Z/03Z/06Z with values 1000/1003/1006 → hourly index gives 1001 at 01Z; NaN before 00Z and after 06Z.
  - `test_ring_eviction_and_reload`: with `n_runs=2` commit three cycles; oldest evicted; a second opened instance `reload()` returns True once then False.
  - `test_select_gfs_cycle_tag`: runs 06Z, 12Z, 18Z; reference 13:00 → `"…_12"`; reference before 06Z → `None`.
- [ ] **Step 2:** Run `.venv/bin/python -m pytest tests/test_gfs_store.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement. Slabs shape `(idim, jdim)` int16 via `np.save` to a temp name then rename (as `writer_ndfd.py`); mmap on read. `NaN → −32768` on write.
- [ ] **Step 4:** Re-run. Expected: PASS.

### Task 3: GFS ingest

**Files:** Create `backend/app/ingest/gfs_ingest.py`; Test `tests/test_gfs_ingest.py`

**Interfaces:**
- Consumes: Task 1 config; Task 2 `GFSStore`; `IngestLock`, `LockError`, `cycle_tag_in_ring_buffer`, `setup_logging` from `ingest/_common.py`.
- Produces:
  - `@dataclass IdxEntry(msg_no: int, offset: int, short: str, level: str)`; `parse_idx(text: str) -> list[IdxEntry]`
  - `field_byte_range(entries: list[IdxEntry], short: str, level: str) -> tuple[int, Optional[int]]` (start, end-inclusive or `None` for last message; `KeyError` if absent)
  - `crop_to_conus(values: np.ndarray, lats: np.ndarray, lons: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]` — returns values/lat/lon with lat ascending, lon in 0–360 within the config ranges
  - `decode_field(grib_bytes: bytes) -> tuple[np.ndarray, np.ndarray, np.ndarray]` (values 2-D, lats 1-D, lons 1-D, via eccodes `codes_new_from_message`)
  - `latest_complete_cycle(fs, now: datetime) -> Optional[datetime]` — newest of the last 6 cycle times (naive UTC, 6-hourly) whose `f261.idx` exists
  - `run_gfs_ingestion(workers: int = 6, force: bool = False, dry_run: bool = False) -> Optional[str]` — returns the committed cycle tag, or `None` if nothing to do
  - `main()` CLI: `python -m backend.app.ingest.gfs_ingest [--dry-run] [--force] [--workers N] [-v]`

- [ ] **Step 1: Write failing tests** using idx text copied verbatim from the real file (`gfs.t18z.pgrb2.0p25.f003.idx` lines for `PRMSL`, `PRES:surface`, `HGT:surface`, as shown in the design session):
  - `test_parse_idx_and_range`: `field_byte_range(parse_idx(text), "PRES", "surface")` returns `(394492914, 395327536)` (next message offset − 1); last message returns `(offset, None)`; `"NOPE"` raises `KeyError`.
  - `test_crop_to_conus`: synthetic 0.25° global grid (lat 90→−90 descending, lon 0–359.75); output lat ascending within 20–55, lon within 225–300, shape `(141, 301)`, and `values[i,j]` still corresponds to the returned lat/lon (use `values = lat*1000+lon`).
  - `test_latest_complete_cycle`: fake `fs.exists` returning True only for 12Z day-N f261.idx with `now`=18:30 day N → returns 12Z; all False → `None`.
- [ ] **Step 2:** Run `.venv/bin/python -m pytest tests/test_gfs_ingest.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement the pure helpers first, then `run_gfs_ingestion`: anonymous `s3fs`; skip when `cycle_tag_in_ring_buffer` (unless `force`); `ThreadPoolExecutor` fetch of each step's `PRES` range via `fs.cat_file(path, start, end+1)` with 3 retries; fetch `HGT:surface` from f000 once; decode and crop; `store.begin_run()` / `write_slab` per step / `write_terrain` (only if absent or changed) / `commit_run` with valid_times = cycle time + step hours. If any step fails after retries, raise `RuntimeError` without committing. Create the store via `GFSStore.init` on first run using the cropped lat/lon. Use `IngestLock(GFS_LOCK_FILE, "gfs ingestion")`; exit code 1 on `LockError`/`RuntimeError` like `ingest/__main__.py`.
- [ ] **Step 4:** Re-run tests. Expected: PASS.
- [ ] **Step 5 (live, network):** `GFS_DATA_DIR=<scratchpad>/gfs .venv/bin/python -m backend.app.ingest.gfs_ingest --dry-run -v` reports the latest complete cycle; then a real run into the scratchpad dir. Expected: 88 slabs, `ring_state.json` with one run, total wall time under ~5 min. Spot-check `GFSStore.open(...).get_point(43.07, -89.4)`: pressure ≈ 960–1000 hPa, terrain ≈ 250–300 m. (Madison, WI is expected near 980 hPa.)

### Task 4: Blend API integration

**Files:** Modify `backend/app/blend_main.py`, `routers/blend_forecast.py`, `routers/blend_variables.py`, `routers/blend_status.py`; Test `tests/test_blend_gfs.py`

**Interfaces:**
- Consumes: Task 1 `density_altitude` functions and `f_to_c`; Task 2 `GFSStore`, `GFSPoint`, `select_gfs_cycle_tag`, `PointOutsideGridError`.
- Produces: `app.state.gfs_store: Optional[GFSStore]`; `_open_gfs(app)` in `blend_main.py`; `admin_reload` also reloads GFS and returns `gfs_changed`, `gfs_cycle`; new `BLEND_RULES` entries with strategies `"gfs"` (`surface_pressure`, `model_terrain_height`) and `"gfs_derived"` (`station_pressure`, `density_altitude`); module-level `GFS_VARIABLE_INFO: dict[str, dict]` (keys `units`, `response_key`, `description`, `decimals`, `source`) used by the route and `/variables`.

- [ ] **Step 1: Write failing tests** in `tests/test_blend_gfs.py`. Fixture builds a real `GFSStore` in `tmp_path` (small grid covering 43 N, 271 E; pressure 980 hPa, terrain 270 m, hourly-spaced 3-hourly steps covering the test window), sets `app.state` from `backend.app.blend_main` manually (no lifespan), fakes an NBM store (`is_ready`, `current_cycle_tag`, `current_cycle_time`, `available_runs`) and monkeypatches `backend.app.routers.blend_forecast.query_forecast` to return a fixed hourly DataFrame (temperature 80 °F, dewpoint 60 °F), grid point (43.0, −89.0). All requests pass `start=` to fix the time axis.
  - `test_raw_fields_without_elevation`: `vars=surface_pressure,model_terrain_height` → 200; pressure ≈ 980, terrain 270 constant; `*_source` `"gfs"`.
  - `test_da_requires_elevation`: `vars=density_altitude,station_pressure` without `elevation_m` → 200, both arrays all `null`.
  - `test_da_with_elevation`: `elevation_m=270` → `station_pressure_hPa ≈ 980` (±0.5) and `density_altitude_ft` equal to `density_altitude_ft(980, 26.67, 15.56)` (±2); `_source` `"gfs+derived"`.
  - `test_temperature_dewpoint_not_leaked`: DA-only request response has no `temperature_F` key.
  - `test_da_alone_has_time_axis`: `vars=density_altitude` alone → 200, `length > 0`.
  - `test_outside_grid_nulls`: `lat=60` → 200 with null GFS arrays; `temperature` requested alongside is still populated.
  - `test_gfs_store_absent`: `app.state.gfs_store=None` → 200, nulls, other variables unaffected.
  - `test_age_hours_older_than_retained`: `age_hours` beyond the oldest GFS cycle → nulls, 200.
  - `test_missing_dewpoint_hours_null_only_those`: monkeypatched DataFrame with NaN dewpoint at two hours → DA null at exactly those hours.
  - `test_existing_variables_unchanged`: request `temperature` only; response keys exactly as before (no `gfs_runtime`).
  - `test_variables_catalog_lists_gfs`: `GET /variables` includes the four new names with `sources` containing `"gfs"`.
- [ ] **Step 2:** Run `.venv/bin/python -m pytest tests/test_blend_gfs.py -v`. Expected: FAIL.
- [ ] **Step 3: `blend_main.py`:** add `_open_gfs` modelled on `_open_ndfd` (store absent → `None` + warning), call from `_open_stores`, extend `admin_reload` as in Interfaces. No archive sweep for GFS.
- [ ] **Step 4: `blend_forecast.py`:**
  - Add `elevation_m: Optional[float] = Query(None, ge=-500.0, le=9000.0, description=...)` to `get_blend_forecast`.
  - Add the four rules and `GFS_VARIABLE_INFO` (units `hPa`, `m`, `hPa`, `ft`; decimals 1, 0, 1, 0); extend `_RESPONSE_KEY_OVERRIDE` with the exact response keys; extend `_units_for` to read `GFS_VARIABLE_INFO`.
  - When any GFS-strategy variable is requested, add `temperature` to the NBM/NDFD fetch sets (time-axis anchor); when a `gfs_derived` variable is requested also add `dewpoint`. Merge these via `_merge_series` into a local dict used for the calculation; only emit them in the response if the caller requested them.
  - After the unified index and `actual_lat/lon` exist, run one GFS block wrapped in `try/except Exception` (log warning → all-null arrays): choose cycle tag (`None` when `age_hours==0`, else `select_gfs_cycle_tag` with reference = chosen NBM runtime, else NDFD runtime); `point = gfs_store.get_point(actual_lat, actual_lon, tag)`; `p = point.pressure_on(unified_index)`; compute station pressure and DA only when `elevation_m is not None`, converting merged T/Td °F→°C. Emit each requested GFS variable with `_round_val` (NaN → null) and source label `"gfs"`/`"gfs+derived"` only where the value is finite. Add `gfs_runtime` (via `_normalise_runtime`) only when a GFS variable was requested and a run was used.
  - Update the module docstring's strategy list.
- [ ] **Step 5: `blend_variables.py` / `blend_status.py`:** catalog entries for the GFS variables built from `GFS_VARIABLE_INFO` (`merge_rule` = the strategy; `sources` `["gfs"]` or `["gfs","derived"]`); status gains the GFS store's readiness, current cycle and run count, modelled on the NDFD block (read `blend_models.py` and extend its pydantic models to match).
- [ ] **Step 6:** Run `.venv/bin/python -m pytest tests -v`. Expected: all new tests PASS and `test_api.py`/`test_wxmonitor.py` unchanged in outcome.

### Task 5: Ops, docs and live verification

**Files:** Create `systemd/wxgfsingest.service`, `systemd/wxgfsingest.timer`; Modify `scripts/wxmonitor.py`, `systemd/wxmonitor@.service` notes, `systemd/` monitor timer (`wxmonitor@gfs.timer`), `ARCHITECTURE.md`, `BACKEND.md`, `CLAUDE.md`, `COMMANDS.md`

- [ ] **Step 1:** Copy `systemd/wxndfdingest.{service,timer}` to the GFS names: `GFS_DATA_DIR=/12TB2/GFS`, `ExecStart=… -m backend.app.ingest.gfs_ingest`, `ExecStartPost` reload of the blend API only (port 8004), lighter limits (`MemoryHigh=4G`, `MemoryMax=6G`); timer `OnCalendar` uses the same 3-hourly marks as the other timers (00,03,…,21 UTC), so a GFS cycle (complete about 4 h after its nominal time) is picked up within 3 h of becoming complete; the ingest exits cleanly with status 0 when there is nothing new.
- [ ] **Step 2:** Add a `gfs` instance to `scripts/wxmonitor.py` following the existing `nbm`/`ndfd` pattern (freshness of the GFS ring state; stale threshold generous, e.g. 12 h) and a `wxmonitor@gfs.timer` mirroring the others. The healthchecks.io UUID is the user's to supply: leave it as the placeholder the other instances document and say so.
- [ ] **Step 3:** Update `ARCHITECTURE.md` (new source, store layout, formula), `BACKEND.md`, `CLAUDE.md` (Current Status, a gotcha line: GFS pressure-only source, surface pressure + model terrain, `elevation_m`), `COMMANDS.md` (ingest and status commands).
- [ ] **Step 4 (live, ask the user first):** the user must approve installing the units (`sudo`) and restarting `wxblendapi` (production). After approval: run one real ingest into `/12TB2/GFS`, restart/reload blend API, then `curl 'http://127.0.0.1:8004/forecast?lat=43.07&lon=-89.41&vars=temperature,dewpoint,surface_pressure,model_terrain_height,density_altitude,station_pressure&elevation_m=262'`. Expected: all arrays populated through the NBM horizon, `gfs_runtime` present; repeating without `elevation_m` gives null DA/station pressure and populated raw fields.
- [ ] **Step 5 (validation):** Compare `station_pressure_hPa` at a station elevation against the METAR archive's altimeter-derived pressure for the same hour (`scripts/metar_archive.py` output) for 2–3 stations; expect agreement within a few hPa. Report the numbers; do not tune to match.
