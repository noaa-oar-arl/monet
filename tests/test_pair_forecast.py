import json
from datetime import timedelta

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from monet.util.combinetool import pair


@pytest.fixture
def forecast():
    valid = pd.date_range("2026-08-02", periods=3, freq="2h")
    lead = pd.Timedelta("24h")
    return xr.Dataset(
        {"value": (("time", "latitude", "longitude"), np.broadcast_to(np.arange(3.0)[:, None, None], (3, 3, 3)))},
        coords={
            "time": valid,
            "valid_time": ("time", valid),
            "forecast_reference_time": ("time", valid - lead),
            "lead_time": ("time", np.full(3, lead.to_timedelta64())),
            "latitude": [39.0, 40.0, 41.0],
            "longitude": [-101.0, -100.0, -99.0],
        },
    )


@pytest.fixture
def stations():
    times = pd.to_datetime(
        ["2026-08-02 02:00", "2026-08-02 01:00", "2026-08-01 23:00", "2026-08-02 01:00", "2026-08-02 02:30", "2026-08-02 05:01"]
    )
    return xr.Dataset(
        {"value": (("time", "siteid"), np.arange(12.0).reshape(6, 2))},
        coords={
            "time": times,
            "siteid": ["A", "B"],
            "latitude": ("siteid", [39.25, 40.25]),
            "longitude": ("siteid", [-100.75, -99.75]),
        },
    )


@pytest.mark.parametrize("method", ["nearest", "bilinear"])
def test_nearest_forecast_selects_values_and_provenance(forecast, stations, method):
    pytest.importorskip("axis")
    pytest.importorskip("dask.array")
    with pair(
        forecast.chunk({"time": 1}), stations, method=method, time_match="nearest", time_tolerance=timedelta(hours=1)
    ) as result:
        assert result.value_model.chunks is not None
        assert callable(result._close)
        assert result.sizes == {"time": 5, "siteid": 2}
        np.testing.assert_array_equal(result.time.values, stations.time[:5].values)
        np.testing.assert_array_equal(result.value.values, stations.value[:5].values)
        np.testing.assert_allclose(result.value_model.transpose("time", "siteid").values, [[1, 1], [1, 1], [0, 0], [1, 1], [1, 1]])
        expected = forecast.isel(time=[1, 1, 0, 1, 1])
        for name, coordinate in (
            ("matched_forecast_reference_time", "forecast_reference_time"),
            ("matched_forecast_valid_time", "valid_time"),
            ("matched_forecast_lead_time", "lead_time"),
        ):
            assert result.coords[name].dims == ("time",)
            np.testing.assert_array_equal(result.coords[name].values, expected[coordinate].values)
        np.testing.assert_array_equal(
            result.forecast_time_offset.values, pd.to_timedelta(["0h", "1h", "1h", "1h", "-30min"]).values
        )
        audit = json.loads(result.attrs["monet_time_match"])
        assert audit["n_paired"] == 5
        assert audit["excluded"]["out_of_time_tolerance"] == 1
        assert pd.Timedelta(audit["policies"]["time_tolerance"]) == pd.Timedelta("1h")


@pytest.mark.parametrize("empty_forecast", [False, True])
def test_nearest_forecast_empty_result(forecast, stations, empty_forecast):
    pytest.importorskip("axis")
    pytest.importorskip("dask.array")
    if empty_forecast:
        forecast = forecast.isel(time=slice(0, 0))
    with pair(forecast.chunk({"time": 1}), stations.isel(time=[5]), time_match="nearest", time_tolerance="1h") as result:
        assert result.sizes == {"time": 0, "siteid": 2}
        assert set(result.value_model.dims) == {"time", "siteid"}
        assert result.value_model.dtype == forecast.value.dtype
        assert result.value_model.chunks is not None
        assert result.matched_forecast_reference_time.dtype.kind == "M"
        assert result.matched_forecast_valid_time.dtype.kind == "M"
        assert result.matched_forecast_lead_time.dtype.kind == "m"
        assert result.forecast_time_offset.dtype.kind == "m"
        assert result.compute().value_model.size == 0
        audit = json.loads(result.attrs["monet_time_match"])
        assert audit["n_paired"] == 0
        assert audit["excluded"]["out_of_time_tolerance"] == 1


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"time_match": "linear"}, "time_match"),
        ({"time_tolerance": "1h"}, "time_match"),
        ({"time_match": "nearest"}, "time_tolerance"),
        ({"time_match": "nearest", "time_tolerance": "-1h"}, "time_tolerance"),
        ({"time_match": "nearest", "time_tolerance": "NaT"}, "time_tolerance"),
        ({"time_match": "nearest", "time_tolerance": 1}, "time_tolerance"),
        ({"time_match": "nearest", "time_tolerance": "1h", "interp_time": True}, "interp_time"),
        ({"time_match": "nearest", "time_tolerance": "1h", "merge": False}, "merge"),
    ],
)
def test_nearest_forecast_rejects_invalid_options(forecast, stations, options, message):
    with pytest.raises(ValueError, match=message):
        pair(forecast, stations, **options)


@pytest.mark.parametrize(
    ("transform", "message"),
    [
        (lambda ds: ds.isel(time=[0, 0]), "unique"),
        (lambda ds: ds.isel(time=[1, 0]), "increasing"),
        (lambda ds: ds.drop_vars("forecast_reference_time"), "forecast_reference_time"),
        (lambda ds: ds.drop_vars("lead_time"), "lead_time"),
        (lambda ds: ds.assign_coords(lead_time=("time", pd.to_timedelta([24, 23, 24], unit="h"))), "single lead"),
        (lambda ds: ds.assign_coords(lead_time=("time", pd.to_timedelta([25, 25, 25], unit="h"))), r"reference.*lead.*valid"),
    ],
)
def test_nearest_forecast_rejects_invalid_stream(forecast, stations, transform, message):
    with pytest.raises(ValueError, match=message):
        pair(transform(forecast), stations, time_match="nearest", time_tolerance="1h")


@pytest.mark.parametrize(
    "transform",
    [
        lambda ds: ds.to_dataframe(),
        lambda ds: ds.value,
        lambda ds: ds.assign_coords(latitude=("time", np.full(ds.sizes["time"], 40.0))),
        lambda ds: ds.assign_coords(latitude=("lat_grid", [39.0, 40.0])),
    ],
)
def test_nearest_forecast_requires_fixed_site_dataset(forecast, stations, transform):
    with pytest.raises(ValueError, match="fixed-site"):
        pair(forecast, transform(stations), time_match="nearest", time_tolerance="1h")
