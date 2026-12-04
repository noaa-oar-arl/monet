"""Rectilinear grid normalization for AXIS remap.

Covers gridded sources/targets that AXIS's RectilinearMidpoint mesh policy
cannot consume directly: separable 2-D lat/lon (GRIB output), descending
axes (reanalysis archives), and degree axes named exactly y/x.
"""

import numpy as np
import pytest
import xarray as xr

from monet.accessors.base import has_axis
from monet.util.resample import resample

pytestmark = pytest.mark.skipif(not has_axis, reason="AXIS not available")


def _separable_2d_source(ny=7, nx=8, extra_dim=False):
    lat1d = np.linspace(90, -90, ny)
    lon1d = np.linspace(0, 350, nx)
    lat2d, lon2d = np.meshgrid(lat1d, lon1d, indexing="ij")
    dims = ("h", "y", "x") if extra_dim else ("y", "x")
    shape = (1, ny, nx) if extra_dim else (ny, nx)
    coords = {"latitude": (("y", "x"), lat2d), "longitude": (("y", "x"), lon2d)}
    if extra_dim:
        coords["h"] = [2.0]
    return xr.Dataset({"TMP": (dims, np.random.rand(*shape))}, coords=coords)


def _yx_target(descending=True):
    lats = [40.0, 35.0, 30.0, 25.0] if descending else [25.0, 30.0, 35.0, 40.0]
    return xr.Dataset(
        {"t2m": (("y", "x"), np.random.rand(4, 5))},
        coords={
            "y": ("y", lats, {"standard_name": "latitude"}),
            "x": ("x", [230.0, 240.0, 250.0, 260.0, 270.0], {"standard_name": "longitude"}),
        },
    )


def test_separable_2d_source_to_descending_yx_target():
    """GCAFS-style 2-D grid remaps onto an ERA5-style descending y/x grid."""
    out = resample(_separable_2d_source(extra_dim=True), _yx_target(), method="bilinear")
    assert dict(out.sizes) == {"h": 1, "y": 4, "x": 5}
    assert "TMP" in out
    assert np.isfinite(out["TMP"].values).any()


def test_yx_target_names_preserve_both_dims():
    """Degree axes named y/x must not collapse a spatial dimension."""
    src = xr.Dataset(
        {"TMP": (("latitude", "longitude"), np.random.rand(7, 8))},
        coords={"latitude": np.linspace(-90, 90, 7), "longitude": np.linspace(0, 350, 8)},
    )
    out = resample(src, _yx_target(descending=False), method="bilinear")
    assert dict(out.sizes) == {"y": 4, "x": 5}


def test_descending_lat_source_sorted():
    """A descending-latitude 1-D source remaps without a monotonicity error."""
    src = xr.Dataset(
        {"TMP": (("y", "x"), np.random.rand(7, 8))},
        coords={
            "latitude": ("y", np.linspace(90, -90, 7)),
            "longitude": ("x", np.linspace(0, 350, 8)),
        },
    )
    out = resample(src, _yx_target(), method="bilinear")
    assert dict(out.sizes) == {"y": 4, "x": 5}


def test_curvilinear_source_unchanged():
    """Non-separable 2-D coords are not reduced (curvilinear path preserved)."""
    from monet.util.resample import _reduce_separable_2d_coords

    lat2d = np.array([[10.0, 11.0], [20.0, 21.0]])
    lon2d = np.array([[0.0, 1.0], [2.0, 3.0]])
    ds = xr.Dataset(
        {"v": (("y", "x"), np.ones((2, 2)))},
        coords={"latitude": (("y", "x"), lat2d), "longitude": (("y", "x"), lon2d)},
    )
    out = _reduce_separable_2d_coords(ds, ds["latitude"], ds["longitude"])
    assert out["latitude"].ndim == 2
