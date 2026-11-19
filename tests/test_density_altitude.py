import numpy as np
import pytest

from backend.app.config_gfs import GFS_STEPS
from backend.app.extraction.density_altitude import (
    adjust_pressure_to_elevation, density_altitude_ft, f_to_c,
)


def da(p, t, td):
    return float(density_altitude_ft(np.array(p), np.array(t), np.array(td)))


def test_isa_sea_level_is_zero():
    assert da(1013.25, 15.0, -80.0) == pytest.approx(0, abs=5)


def test_isa_5000ft():
    assert da(843.07, 5.1, -80.0) == pytest.approx(5000, abs=25)


def test_hot_day_sea_level():
    assert da(1013.25, 35.0, -80.0) == pytest.approx(2275, abs=40)


def test_humidity_raises_da():
    diff = da(1013.25, 35.0, 25.0) - da(1013.25, 35.0, -80.0)
    assert 300 < diff < 550


def test_nan_propagates():
    out = density_altitude_ft(np.array([1013.25, np.nan, 1013.25]),
                              np.array([15.0, 15.0, np.nan]),
                              np.array([5.0, 5.0, 5.0]))
    assert np.isfinite(out[0]) and np.isnan(out[1]) and np.isnan(out[2])


def test_adjust_identity():
    p = np.array([900.0, 1000.0])
    out = adjust_pressure_to_elevation(p, 300.0, 300.0, 15.0, 5.0)
    assert np.allclose(out, p)


def test_adjust_lower_field_raises_pressure():
    out = float(adjust_pressure_to_elevation(np.array(900.0), 1000.0, 900.0, 15.0, 5.0))
    assert 9.5 < out - 900 < 12.0


def test_adjust_extreme_elevations_finite():
    for zf in (-100.0, 3000.0):
        out = float(adjust_pressure_to_elevation(np.array(980.0), 200.0, zf, 15.0, 5.0))
        assert np.isfinite(out) and 400 < out < 1100


def test_f_to_c():
    assert float(f_to_c(np.array(32.0))) == pytest.approx(0)
    assert float(f_to_c(np.array(212.0))) == pytest.approx(100)


def test_gfs_steps():
    assert len(GFS_STEPS) == 93 and GFS_STEPS[0] == 0 and GFS_STEPS[-1] == 276


def test_adjust_matches_isa_for_field_above_terrain():
    # ISA column: 1013.25 hPa at 0 m; field at 1000 m with ISA T there (8.5 C), dry.
    # ISA pressure at 1000 m is 898.75 hPa. Layer below the field is warmer than it.
    out = float(adjust_pressure_to_elevation(np.array(1013.25), 0.0, 1000.0, 8.5, -80.0))
    assert out == pytest.approx(898.75, abs=0.5)


def test_adjust_matches_isa_for_field_below_terrain():
    # Reverse: GFS terrain at 1000 m (898.75 hPa), field at sea level with ISA T 15 C.
    out = float(adjust_pressure_to_elevation(np.array(898.75), 1000.0, 0.0, 15.0, -80.0))
    assert out == pytest.approx(1013.25, abs=0.5)
