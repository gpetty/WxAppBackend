"""
Pure physics functions for station pressure and density altitude.

All functions are numpy-vectorised; NaN in any input gives NaN out.
Temperatures in °C, pressures in hPa, heights in metres.
"""

from __future__ import annotations

import numpy as np

G = 9.80665          # m s-2
RD = 287.05          # J kg-1 K-1, dry air
RV = 461.5           # J kg-1 K-1, water vapour
RHO0 = 1.225         # kg m-3, ISA sea-level density
LAPSE = 0.0065       # K m-1


def f_to_c(t_f) -> np.ndarray:
    return (np.asarray(t_f, dtype=np.float64) - 32.0) * 5.0 / 9.0


def vapor_pressure_hpa(td_c) -> np.ndarray:
    """Actual vapour pressure from dewpoint (Magnus, over water)."""
    td = np.asarray(td_c, dtype=np.float64)
    return 6.1094 * np.exp(17.625 * td / (243.04 + td))


def _virtual_temp_k(t_c, td_c, p_hpa) -> np.ndarray:
    e = vapor_pressure_hpa(td_c)
    return (np.asarray(t_c, dtype=np.float64) + 273.15) / (1.0 - 0.378 * e / p_hpa)


def adjust_pressure_to_elevation(p_gfs_hpa, z_gfs_m, z_field_m, t_c, td_c) -> np.ndarray:
    """
    Hydrostatically move GFS surface pressure from model terrain to field elevation.

    Tv_mean is the field's 2 m virtual temperature moved to the middle of the layer
    between model terrain and field with a standard lapse: the layer is warmer than
    the field when the field is above terrain (dz > 0), colder when below.
    """
    p = np.asarray(p_gfs_hpa, dtype=np.float64)
    dz = np.asarray(z_field_m, dtype=np.float64) - np.asarray(z_gfs_m, dtype=np.float64)
    tv_mean = _virtual_temp_k(t_c, td_c, p) + 0.5 * LAPSE * dz
    return p * np.exp(-G * dz / (RD * tv_mean))


def density_altitude_ft(p_hpa, t_c, td_c) -> np.ndarray:
    """Density altitude (ft) from station pressure, temperature and dewpoint."""
    p = np.asarray(p_hpa, dtype=np.float64)
    t_k = np.asarray(t_c, dtype=np.float64) + 273.15
    e = vapor_pressure_hpa(td_c)
    rho = ((p - e) * 100.0) / (RD * t_k) + (e * 100.0) / (RV * t_k)
    return 145442.16 * (1.0 - (rho / RHO0) ** 0.234969)
