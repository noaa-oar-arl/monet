"""Normalization is internal: it must not change what the caller sees.

AXIS needs monotone rectilinear axes, so remapping rewrites the grid (2-D to
1-D axes, ascending order, canonical coordinate names). Those rewrites leaked
into returned data before: a caller's 2-D lat/lon came back 1-D, and a target
sorted ascending returned values in sorted order while carrying the caller's
original coordinates, which silently mirrored the field. These tests pin the
contract that only the *geometry* is normalized and the caller's layout,
coordinates and sample order are restored.
"""

import numpy as np
import pytest
import xarray as xr

from monet.accessors.base import has_axis
from monet.util.resample import resample

pytestmark = pytest.mark.skipif(not has_axis, reason="AXIS not available")


def _grid(ny=5, nx=8):
    lat1d = np.linspace(80.0, -80.0, ny)  # descending, reanalysis-style
    lon1d = np.linspace(0.0, 350.0, nx)
    lat2d, lon2d = np.meshgrid(lat1d, lon1d, indexing="ij")
    return xr.Dataset(
        {"t2m": (("y", "x"), np.tile(lat1d[:, None], (1, nx)))},
        coords={"latitude": (("y", "x"), lat2d), "longitude": (("y", "x"), lon2d)},
    )


def test_caller_2d_coordinates_are_restored():
    """A reduced 2-D lat/lon comes back 2-D, not as the 1-D meshing axes."""
    target = _grid()
    src = xr.Dataset(
        {"TMP": (("y", "x"), np.random.rand(5, 8))},
        coords={
            "latitude": ("y", np.linspace(80.0, -80.0, 5)),
            "longitude": ("x", np.linspace(0.0, 350.0, 8)),
        },
    )
    out = resample(src, target, method="nearest")
    assert out["latitude"].dims == ("y", "x")
    assert out["longitude"].dims == ("y", "x")
    np.testing.assert_allclose(out["latitude"].values, target["latitude"].values)


def test_descending_target_returns_caller_order():
    """Values follow the caller's descending latitude, not the sorted mesh."""
    lats = np.array([80.0, 40.0, 0.0, -40.0, -80.0])
    src = xr.Dataset(
        {"TMP": (("y", "x"), np.tile(lats[:, None], (1, 8)))},
        coords={
            "latitude": ("y", lats),
            "longitude": ("x", np.linspace(0.0, 350.0, 8)),
        },
    )
    target = xr.Dataset(
        {"t2m": (("y", "x"), np.zeros((5, 8)))},
        coords={
            "latitude": ("y", lats),
            "longitude": ("x", np.linspace(0.0, 350.0, 8)),
        },
    )
    out = resample(src, target, method="nearest")
    # The field is a pure function of latitude, so a mirrored/permuted axis
    # shows up as values that no longer match the returned latitude labels.
    np.testing.assert_allclose(out["latitude"].values, target["latitude"].values)
    np.testing.assert_allclose(out["TMP"].values[:, 0], lats)
    np.testing.assert_allclose(out["TMP"].values[:, -1], lats)


def test_point_layout_is_not_sorted():
    """A trajectory shares one dimension; sorting it would permute samples."""
    from monet.util.resample import _sort_ascending_spatial_axes

    n = 6
    lats = np.linspace(60.0, -60.0, n)  # descending along the track
    lons = np.linspace(0.0, 50.0, n)
    track = xr.Dataset(
        {"PM25": ("node", np.arange(n, dtype=float))},
        coords={"node": np.arange(n), "latitude": ("node", lats), "longitude": ("node", lons)},
    )
    out, orders = _sort_ascending_spatial_axes(track)
    assert orders == {}
    np.testing.assert_allclose(out["latitude"].values, lats)
    np.testing.assert_allclose(out["PM25"].values, np.arange(n, dtype=float))

    rectilinear = xr.Dataset(
        {"TMP": (("y", "x"), np.zeros((4, 3)))},
        coords={"latitude": ("y", [40.0, 30.0, 20.0, 10.0]), "longitude": ("x", [0.0, 10.0, 20.0])},
    )
    sorted_ds, orders = _sort_ascending_spatial_axes(rectilinear)
    assert orders["y"] is not None
    np.testing.assert_allclose(sorted_ds["latitude"].values, [10.0, 20.0, 30.0, 40.0])
