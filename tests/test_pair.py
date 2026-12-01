from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import xarray as xr

try:
    import dask.array as da
    import dask.dataframe as dd

    has_dask = True
except ImportError:
    has_dask = False

from monet.util.combinetool import pair


@pytest.fixture(autouse=True)
def mock_regridding_available(monkeypatch):
    """Ensure regridding backend is seen as available for tests that use mocks."""
    import monet.accessors.base
    import monet.util.resample

    monkeypatch.setattr(monet.accessors.base, "has_axis", True)
    monkeypatch.setattr(monet.util.resample, "has_axis", True)


@pytest.fixture
def sample_model():
    nx, ny = 10, 10
    data = np.random.rand(24, ny, nx)
    times = pd.date_range("2023-01-01", periods=24, freq="h")
    lats = np.linspace(30, 50, ny)
    lons = np.linspace(-120, -70, nx)

    ds = xr.Dataset(
        data_vars={"ozone": (("time", "y", "x"), data)},
        coords={
            "time": times,
            "latitude": (("y", "x"), np.meshgrid(lons, lats)[1]),
            "longitude": (("y", "x"), np.meshgrid(lons, lats)[0]),
        },
    )
    return ds


@pytest.fixture
def sample_obs_df():
    times = pd.date_range("2023-01-01", periods=24, freq="h")
    df = pd.DataFrame(
        {
            "time": np.repeat(times, 2),
            "siteid": ["A", "B"] * 24,
            "latitude": [35.0, 45.0] * 24,
            "longitude": [-100.0, -80.0] * 24,
            "obs_val": np.random.rand(48),
        }
    )
    return df


@pytest.fixture
def sample_obs_ds(sample_obs_df):
    return sample_obs_df.set_index(["time", "siteid"]).to_xarray()


def test_pair_xarray_eager(sample_model, sample_obs_ds):
    with patch("monet.util.resample.resample") as mock_resample:
        # Create a dummy result from resample
        # It should have the same dimensions as the target (time, x)
        dummy_data = np.random.rand(24, 2)
        mock_resample.return_value = xr.Dataset(
            data_vars={"ozone": (("time", "x"), dummy_data)},
            coords={"time": sample_obs_ds.time, "x": [0, 1], "siteid": (("x"), ["A", "B"])},
        )

        mock_resample.return_value = mock_resample.return_value.rename({"time": "valid_time"})
        result = pair(sample_model, sample_obs_ds)

        assert isinstance(result, xr.Dataset)
        assert "ozone" in result.data_vars
        assert "obs_val" in result.data_vars
        assert result.ozone.shape == (24, 2)
        mock_resample.assert_called_once()


@pytest.mark.skipif(not has_dask, reason="dask not installed")
def test_pair_xarray_lazy(sample_model, sample_obs_ds):
    # Make model lazy
    sample_model = sample_model.chunk({"time": 6})

    with patch("monet.util.resample.resample") as mock_resample:
        # Create a dummy lazy result
        dummy_data = da.random.random((24, 2), chunks=(6, 2))
        mock_resample.return_value = xr.Dataset(
            data_vars={"ozone": (("time", "x"), dummy_data)}, coords={"time": sample_obs_ds.time, "x": [0, 1]}
        )

        mock_resample.return_value = mock_resample.return_value.rename({"time": "valid_time"})
        result = pair(sample_model, sample_obs_ds)

        assert isinstance(result, xr.Dataset)
        assert result.ozone.chunks is not None
        assert result.ozone.chunks[0][0] == 6


def test_pair_pandas_eager(sample_model, sample_obs_df):
    with patch("monet.util.resample.resample") as mock_resample:
        # Resample is called for unique locations (2 sites)
        dummy_data = np.random.rand(24, 2)
        mock_resample.return_value = xr.Dataset(
            data_vars={"ozone": (("time", "x"), dummy_data)},
            coords={"time": sample_model.time, "x": [0, 1], "siteid": (("x"), ["A", "B"])},
        )

        result = pair(sample_model, sample_obs_df)

        assert isinstance(result, pd.DataFrame)
        assert "ozone" in result.columns
        assert len(result) == len(sample_obs_df)


@pytest.mark.skipif(not has_dask, reason="dask not installed")
def test_pair_dask_lazy(sample_model, sample_obs_df):
    # Make model lazy
    sample_model = sample_model.chunk({"time": 6})
    # Make obs lazy
    obs_ddf = dd.from_pandas(sample_obs_df, npartitions=2)

    with patch("monet.util.resample.resample") as mock_resample:
        dummy_data = da.random.random((24, 2), chunks=(6, 2))
        mock_resample.return_value = xr.Dataset(
            data_vars={"ozone": (("time", "x"), dummy_data)},
            coords={"time": sample_model.time, "x": [0, 1], "siteid": (("x"), ["A", "B"])},
        )

        result = pair(sample_model, obs_ddf)

        assert isinstance(result, dd.DataFrame)
        # Check that it's still lazy
        assert "ozone" in result.columns
        computed = result.compute()
        assert len(computed) == len(sample_obs_df)
        assert not computed.ozone.isnull().all()


def test_accessor_pair(sample_model, sample_obs_df):
    with patch("monet.util.resample.resample") as mock_resample:
        dummy_data = np.random.rand(24, 2)
        mock_resample.return_value = xr.Dataset(
            data_vars={"ozone": (("time", "x"), dummy_data)},
            coords={"time": sample_model.time, "x": [0, 1], "siteid": (("x"), ["A", "B"])},
        )

        # Test DataArray accessor
        res1 = sample_model.ozone.monet.pair(sample_obs_df)
        assert isinstance(res1, pd.DataFrame)

        # Test Dataset accessor
        res2 = sample_model.monet.pair(sample_obs_df)
        assert isinstance(res2, pd.DataFrame)

        # Test Pandas accessor
        res3 = sample_obs_df.monet.pair(sample_model)
        assert isinstance(res3, pd.DataFrame)


def test_pair_gridded_to_gridded(sample_model):
    # Create another gridded dataset (obs)
    nx, ny = 5, 5
    data = np.random.rand(24, ny, nx)
    times = pd.date_range("2023-01-01", periods=24, freq="h")
    lats = np.linspace(35, 45, ny)
    lons = np.linspace(-110, -90, nx)

    obs_gridded = xr.Dataset(
        data_vars={"obs_ozone": (("time", "y", "x"), data)},
        coords={
            "time": times,
            "latitude": (("y", "x"), np.meshgrid(lons, lats)[1]),
            "longitude": (("y", "x"), np.meshgrid(lons, lats)[0]),
        },
    )

    # Pair gridded to gridded
    with patch("monet.util.resample.resample") as mock_resample:
        # Resample should return data on the obs grid
        dummy_data = np.random.rand(24, ny, nx)
        mock_resample.return_value = xr.Dataset(data_vars={"ozone": (("time", "y", "x"), dummy_data)}, coords=obs_gridded.coords)

        result = pair(sample_model, obs_gridded)

        assert isinstance(result, xr.Dataset)
        assert "ozone" in result.data_vars
        assert "obs_ozone" in result.data_vars
        assert result.ozone.shape == (24, 5, 5)


def test_pair_pandas_obs_lazy_model(sample_model, sample_obs_df):
    if not has_dask:
        pytest.skip("dask not installed")
    # Make model lazy
    sample_model = sample_model.chunk({"time": 6})

    with patch("monet.util.resample.resample") as mock_resample:
        dummy_data = da.random.random((24, 2), chunks=(6, 2))
        mock_resample.return_value = xr.Dataset(
            data_vars={"ozone": (("time", "x"), dummy_data)},
            coords={"time": sample_model.time, "x": [0, 1], "siteid": (("x"), ["A", "B"])},
        )

        result = pair(sample_model, sample_obs_df)

        # Result should be dask because model was dask
        assert isinstance(result, dd.DataFrame)
        assert "ozone" in result.columns
        assert len(result.compute()) == len(sample_obs_df)


def test_pair_dataframe_interp_time(sample_model, sample_obs_df):
    with patch("monet.util.resample.resample") as mock_resample:
        dummy_data = np.random.rand(24, 2)
        mock_resample.return_value = xr.Dataset(
            data_vars={"ozone": (("time", "x"), dummy_data)},
            coords={"time": sample_model.time, "x": [0, 1], "siteid": (("x"), ["A", "B"])},
        )

        # Request time interpolation
        result = pair(sample_model, sample_obs_df, interp_time=True)

        assert isinstance(result, pd.DataFrame)
        assert "ozone" in result.columns
        # resample should have been called, and then interp
        mock_resample.assert_called_once()


def test_pair_xarray_duplicate_time_does_not_raise(sample_model):
    """pair() must not raise when obs has duplicate time coordinate labels.

    This happens for multi-site datasets stored as a flat xarray object where
    the same timestamp appears once per station.  xr.merge previously raised
    InvalidIndexError during alignment; the fix bypasses merge and assigns
    model variables directly onto obs.
    """
    # Build obs with duplicate times: 3 timestamps × 2 sites stored along a
    # single 'points' dimension so that each time value appears twice.
    times_dup = pd.to_datetime(["2023-01-01", "2023-01-01", "2023-01-02", "2023-01-02", "2023-01-03", "2023-01-03"])
    n_pts = len(times_dup)
    obs_dup = xr.Dataset(
        data_vars={"obs_val": (("points",), np.random.rand(n_pts))},
        coords={
            "time": (("points",), times_dup),
            "latitude": (("points",), [35.0, 45.0] * 3),
            "longitude": (("points",), [-100.0, -80.0] * 3),
        },
    )

    # Paired result has the same shape as obs_dup
    dummy_ozone = np.random.rand(n_pts)
    paired_ds = xr.Dataset(
        data_vars={"ozone": (("points",), dummy_ozone)},
        coords={
            "time": (("points",), times_dup),
            "latitude": (("points",), obs_dup.latitude.values),
            "longitude": (("points",), obs_dup.longitude.values),
        },
    )

    with patch("monet.util.resample.resample", return_value=paired_ds):
        result = pair(sample_model, obs_dup)

    assert isinstance(result, xr.Dataset)
    assert "ozone" in result.data_vars
    assert "obs_val" in result.data_vars
    assert result.sizes["points"] == n_pts


def test_pair_fixed_point_matches_observation_times(sample_model, sample_obs_ds):
    """Fixed-site point observations are matched on time after spatial remapping."""
    obs = sample_obs_ds.isel(time=[1, 4, 9])
    model = sample_model.rename({"time": "valid_time"})
    values = np.broadcast_to(np.arange(24)[:, None], (24, 2)).astype(float)
    remapped = xr.Dataset(
        {"ozone": (("valid_time", "siteid"), values)},
        coords={"valid_time": model.valid_time, "siteid": obs.siteid},
    )

    with patch("monet.util.resample.resample", return_value=remapped):
        result = pair(model, obs)

    assert result.sizes["time"] == 3
    np.testing.assert_array_equal(result.ozone.isel(siteid=0).values, [1.0, 4.0, 9.0])
    np.testing.assert_array_equal(result.time.values, obs.time.values)


def test_pair_preserves_remap_close_callback(sample_model, sample_obs_ds):
    """The final paired dataset retains remap cleanup after xarray operations."""
    closed = []
    remapped = xr.Dataset(
        {"ozone": (("valid_time", "siteid"), np.ones((24, 2)))},
        coords={"valid_time": sample_model.time.values, "siteid": sample_obs_ds.siteid},
    )
    remapped.set_close(lambda: closed.append(True))

    with patch("monet.util.resample.resample", return_value=remapped):
        result = pair(sample_model, sample_obs_ds)

    result.close()
    assert closed == [True]


def test_pair_model_with_valid_time_mirror(sample_model, sample_obs_ds):
    """A CF-normalized model carrying both time and a valid_time mirror pairs.

    Regression: renaming time -> valid_time used to raise
    ``ValueError: the new name 'valid_time' conflicts`` when the model already
    had a valid_time mirror of its sample axis.
    """
    model = sample_model.assign_coords(valid_time=sample_model["time"])
    values = np.broadcast_to(np.arange(24)[:, None], (24, 2)).astype(float)
    remapped = xr.Dataset(
        {"ozone": (("valid_time", "siteid"), values)},
        coords={"valid_time": sample_model.time.values, "siteid": sample_obs_ds.siteid},
    )

    with patch("monet.util.resample.resample", return_value=remapped):
        result = pair(model, sample_obs_ds)

    assert "ozone" in result.data_vars
    assert result.sizes["time"] == 24
    np.testing.assert_array_equal(result.time.values, sample_obs_ds.time.values)
