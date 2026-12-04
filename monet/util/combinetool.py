import json
import typing as t
from datetime import timedelta

import numpy as np
import pandas as pd
import xarray as xr
from pandas import Series, merge_asof

try:
    import dask.dataframe as dd

    has_dask_df = True
except ImportError:
    has_dask_df = False


#: Suffix ``pair`` applies to model fields whose names collide with observations.
DEFAULT_SUFFIX = "_model"


def resolve_model_field(
    data: xr.Dataset,
    name: str,
    *,
    model_dim: str = "model",
    suffix: str = DEFAULT_SUFFIX,
) -> str:
    """Return the field that holds a **model's** values for ``name``.

    :func:`pair` keeps the observation under its original name and renames the
    model side to ``<name><suffix>``. A caller that then reads ``name`` for the
    model gets the *observation*, so comparing the two reports zero error and
    perfect skill — a silent failure that looks like a good forecast.

    This resolves the role, preferring the field that actually spans
    ``model_dim``:

    * ``name`` spans ``model_dim`` -> ``name`` (no collision occurred);
    * ``<name><suffix>`` exists    -> that field;
    * otherwise ``name`` unchanged, so the caller's own missing-variable error
      still describes what was asked for.

    Parameters
    ----------
    data
        Dataset produced by :func:`pair` (or any dataset following its naming).
    name
        Requested variable name.
    model_dim
        Dimension that identifies models. Pass ``None`` to disable the check.
    suffix
        Suffix :func:`pair` used.

    Returns
    -------
    str
        The name to read for the model role.

    Examples
    --------
    >>> paired = pair(model_ds, obs_ds)
    >>> obs_var = "temperature"
    >>> mod_var = resolve_model_field(paired, "temperature")   # 'temperature_model'
    """
    if not isinstance(data, xr.Dataset) or not isinstance(name, str) or not name:
        return name
    alternative = f"{name}{suffix}"
    if name in data.variables:
        spans_models = bool(model_dim) and model_dim in data[name].dims
        if spans_models:
            return name
        if alternative in data.variables:
            return alternative
        return name
    if alternative in data.variables:
        return alternative
    return name


def pair(
    model: xr.Dataset | xr.DataArray,
    obs: xr.Dataset | xr.DataArray | pd.DataFrame | t.Any,
    *,
    method: str = "nearest",
    interp_time: bool = False,
    suffix: str = DEFAULT_SUFFIX,
    merge: bool = True,
    time_match: t.Literal["nearest"] | None = None,
    time_tolerance: str | timedelta | None = None,
    **kwargs: t.Any,
) -> xr.Dataset | xr.DataArray | pd.DataFrame | t.Any:
    """Unified interface for pairing model and observation data.

    Supports xarray (Dataset/DataArray) and DataFrame (pandas/dask) objects.
    Maintains laziness for Dask-backed objects.
    Supports both CF/COARDS and UGRID conventions via automatic standardization.

    Parameters
    ----------
    model : xarray.Dataset or xarray.DataArray
        Model data (usually gridded).
    obs : xarray.Dataset, xarray.DataArray, pandas.DataFrame, or dask.dataframe.DataFrame
        Observation data.
    method : str, default 'nearest'
        Spatial interpolation method.
    interp_time : bool, default False
        Whether to interpolate in time.
    suffix : str, default '_model'
        Suffix for model variables if names conflict.
    merge : bool, default True
        Whether to merge the paired data with the original observations.
    time_match : {'nearest'}, optional
        Match a single forecast lead stream to a fixed-site observation Dataset.
        Forecast records must have increasing, unique datetime valid times
        (`valid_time`, or `time` if absent), datetime `forecast_reference_time`
        and timedelta `lead_time` coordinates.
    time_tolerance : str or datetime.timedelta, optional
        Required with `time_match='nearest'`. The maximum absolute time offset,
        inclusive and nonnegative. Ties select the later forecast valid time.
    **kwargs : dict
        Additional arguments passed to regridding backend.

    Returns
    -------
    xarray.Dataset, xarray.DataArray, pandas.DataFrame, or dask.dataframe.DataFrame
        Matched object of the same type as `obs`. With nearest forecast time
        matching, observation rows outside the tolerance are omitted. The result
        includes matched forecast reference, valid and lead times, the signed
        forecast-minus-observation time offset and a JSON `monet_time_match`
        attribute reporting matched and excluded time rows.

    Examples
    --------
    >>> paired_df = pair(model_ds, obs_df, method='bilinear')
    """
    if time_match == "nearest":
        if interp_time or not merge:
            raise ValueError("time_match='nearest' requires interp_time=False and merge=True")
        if not isinstance(time_tolerance, str | timedelta):
            raise ValueError("time_tolerance must be a finite nonnegative duration string or timedelta")
        try:
            tolerance = pd.Timedelta(time_tolerance)
        except (ValueError, OverflowError) as exc:
            raise ValueError("time_tolerance must be a finite nonnegative duration") from exc
        if pd.isna(tolerance) or tolerance < pd.Timedelta(0):
            raise ValueError("time_tolerance must be a finite nonnegative duration")
        return _pair_forecast(model, obs, method=method, suffix=suffix, tolerance=tolerance, **kwargs)
    if time_match is not None or time_tolerance is not None:
        raise ValueError("Use time_match='nearest' with an explicit time_tolerance")
    if isinstance(obs, xr.Dataset | xr.DataArray):
        return _pair_xarray(model, obs, method=method, interp_time=interp_time, suffix=suffix, merge=merge, **kwargs)
    elif isinstance(obs, pd.DataFrame) or (has_dask_df and isinstance(obs, dd.DataFrame)):
        return _pair_dataframe(model, obs, method=method, interp_time=interp_time, suffix=suffix, merge=merge, **kwargs)
    else:
        raise TypeError(f"Unsupported type for obs: {type(obs)}")


def _pair_forecast(
    model: xr.Dataset | xr.DataArray,
    obs: t.Any,
    *,
    method: str,
    suffix: str,
    tolerance: pd.Timedelta,
    **kwargs: t.Any,
) -> xr.Dataset:
    """Match one fixed forecast lead stream to observation time rows."""
    if not isinstance(obs, xr.Dataset):
        raise ValueError("time_match='nearest' requires a fixed-site xarray Dataset")
    lat_name, lon_name = obs.monet._detect_latlon_names(obs)
    if (
        not lat_name
        or not lon_name
        or obs[lat_name].ndim != 1
        or obs[lat_name].dims != obs[lon_name].dims
        or "time" in obs[lat_name].dims
    ):
        raise ValueError("time_match='nearest' requires fixed-site latitude and longitude on one station dimension")
    if "time" not in obs.coords or obs.time.dims != ("time",) or obs.time.dtype.kind != "M":
        raise ValueError("Observation time must be a one-dimensional datetime coordinate")
    obs_index = pd.DatetimeIndex(obs.time.values)
    if obs_index.hasnans:
        raise ValueError("Observation time must not contain missing values")

    valid = model.coords.get("valid_time", model.coords.get("time"))
    if valid is None or valid.ndim != 1 or valid.dtype.kind != "M":
        raise ValueError("Forecast valid_time must be a one-dimensional datetime coordinate")
    (sample_dim,) = valid.dims
    valid_index = pd.DatetimeIndex(valid.values)
    if valid_index.hasnans or not valid_index.is_unique or not valid_index.is_monotonic_increasing:
        raise ValueError("Forecast valid times must be nonmissing, increasing and unique within one lead stream")

    def forecast_values(name: str, kind: str) -> np.ndarray:
        coord = model.coords.get(name)
        if coord is None or coord.dims not in ((), (sample_dim,)) or coord.dtype.kind != kind:
            raise ValueError(f"Forecast {name} must be a canonical coordinate on {sample_dim!r} or scalar")
        values = coord.values
        if np.isnat(values).any():
            raise ValueError(f"Forecast {name} must not contain missing values")
        return np.broadcast_to(values, valid.shape)

    reference = forecast_values("forecast_reference_time", "M")
    lead = forecast_values("lead_time", "m")
    if lead.size and np.any(lead != lead[0]):
        raise ValueError("Forecast input must describe a single lead stream")
    if np.any(lead < np.timedelta64(0, "s")):
        raise ValueError("Forecast lead time must be nonnegative")
    if not np.array_equal(reference + lead, valid.values):
        raise ValueError("Forecast reference time plus lead time must equal valid time")

    positions = valid_index.get_indexer(obs_index, method="nearest", tolerance=tolerance)
    accepted = positions >= 0
    selected = positions[accepted]
    # Supply the point geometry explicitly so AXIS cannot interpret two station
    # coordinates as independent latitude and longitude axes.
    (station_dim,) = obs[lat_name].dims
    target = xr.Dataset(coords={lat_name: obs[lat_name], lon_name: obs[lon_name]})
    axis_station_dim = "_monet_station_cell"
    target = target.rename_dims({station_dim: axis_station_dim})
    target["_monet_station_mesh"] = xr.DataArray(
        np.int32(0),
        attrs={"cf_role": "mesh_topology", "topology_dimension": 0, "node_coordinates": f"{lon_name} {lat_name}"},
    )
    obs = obs.isel(time=accepted)
    model = model.isel({sample_dim: selected}).drop_vars(["valid_time", "forecast_reference_time", "lead_time"], errors="ignore")
    if sample_dim != "time":
        model = model.rename({sample_dim: "time"})
    model = model.assign_coords(time=obs.time)
    paired = target.monet.remap(model, method=method, **kwargs)
    remap_close = getattr(paired, "_close", None)
    if station_dim in paired.coords:
        paired = paired.swap_dims({axis_station_dim: station_dim})
    else:
        paired = paired.rename({axis_station_dim: station_dim})

    if isinstance(paired, xr.DataArray):
        name = paired.name or "model_data"
        paired = paired.to_dataset(name=name + suffix if name in obs.variables else name)
    else:
        paired = paired.rename({name: name + suffix for name in paired.data_vars if name in obs.variables})

    from .conventions import update_history

    update_history(paired, "Paired with observations via monet.pair")
    result = xr.merge([obs, paired], join="exact", compat="override")
    result = result.assign_coords(
        matched_forecast_reference_time=("time", reference[selected]),
        matched_forecast_valid_time=("time", valid.values[selected]),
        matched_forecast_lead_time=("time", lead[selected]),
        forecast_time_offset=("time", valid.values[selected] - obs.time.values),
    )
    result.attrs["monet_time_match"] = json.dumps(
        {
            "n_paired": selected.size,
            "excluded": {"out_of_time_tolerance": positions.size - selected.size},
            "policies": {"time_tolerance": tolerance.isoformat()},
        }
    )
    if remap_close is not None:
        result.set_close(remap_close)
    return result


def _pair_xarray(
    model: xr.Dataset | xr.DataArray,
    obs: xr.Dataset | xr.DataArray,
    *,
    method: str = "nearest",
    interp_time: bool = False,
    suffix: str = DEFAULT_SUFFIX,
    merge: bool = True,
    **kwargs: t.Any,
) -> xr.Dataset | xr.DataArray:
    """Pair xarray model with xarray observations."""

    def _ensure_lat_lon_aliases(ds: xr.Dataset | xr.DataArray) -> xr.Dataset | xr.DataArray:
        """Add `lat`/`lon` coordinate aliases when only `latitude`/`longitude` exist."""
        out = ds
        if "lat" not in out.coords and "latitude" in out.coords:
            out = out.assign_coords(lat=out["latitude"])
        if "lon" not in out.coords and "longitude" in out.coords:
            out = out.assign_coords(lon=out["longitude"])
        return out

    model = _ensure_lat_lon_aliases(model)
    obs = _ensure_lat_lon_aliases(obs)

    # Use remap via accessor - convention aware

    # Detect if we have a trajectory (time-varying coordinates)
    lat_name, lon_name = obs.monet._detect_latlon_names(obs)
    is_trajectory = False
    if lat_name and "time" in obs[lat_name].dims:
        is_trajectory = True
    elif lon_name and "time" in obs[lon_name].dims:
        is_trajectory = True

    if is_trajectory:
        # Temporarily separate model valid times from observation times so
        # spatial remapping cannot align their independent time coordinates.
        target_grid = obs
        time_matching = True
    elif "time" in obs.dims and lat_name and lon_name and obs[lat_name].dims == obs[lon_name].dims and len(obs[lat_name].dims) == 1:
        # Fixed-site observations still need model values matched at each
        # observation time after spatial remapping, even when their locations
        # do not vary with time. Gridded observations keep their existing
        # time-alignment behavior.
        target_grid = _ensure_lat_lon_aliases(obs.isel(time=0).drop_vars("time", errors="ignore"))
        time_matching = True
    else:
        target_grid = obs
        time_matching = False

    time_dim = None
    if time_matching:
        if "time" in model.dims:
            # A forecast model may carry a valid_time mirror of its time axis
            # (CF normalization). Drop the redundant mirror before renaming so
            # the rename cannot conflict; the per-sample values stay on time.
            if "valid_time" in model.variables and "valid_time" not in model.dims:
                model = model.drop_vars("valid_time")
            model = model.rename({"time": "valid_time"})
            time_dim = "valid_time"
        elif "valid_time" in model.dims:
            time_dim = "valid_time"

    paired = target_grid.monet.remap(model, method=method, **kwargs)
    # Keep the remapper alive through subsequent xarray transforms and merge.
    remap_close = getattr(paired, "_close", None)

    if time_matching and time_dim is not None:
        if interp_time:
            paired = paired.interp({time_dim: obs.time})
        else:
            paired = paired.sel({time_dim: obs.time}, method="nearest")
        if time_dim in paired.dims and time_dim != "time":
            paired = paired.rename({time_dim: "time"})
        if time_dim in paired.coords and time_dim != "time":
            paired = paired.drop_vars(time_dim, errors="ignore")

    # Handle suffixes
    if isinstance(model, xr.DataArray):
        if model.name in obs.variables:
            paired.name = str(model.name) + suffix
    else:  # Dataset
        for var in model.data_vars:
            if var in obs.variables:
                paired = paired.rename({var: var + suffix})

    # Update history
    from .conventions import update_history

    update_history(paired, "Paired with observations via monet.pair")

    if merge:
        # xr.merge aligns on shared dimensions before combining, which raises
        # errors if coordinate variables have different values. We drop coordinate
        # variables from paired that are already present in obs to prevent clashing.
        if isinstance(obs, xr.Dataset):
            coords_to_drop = [c for c in paired.coords if c in obs.coords and c != "time"]
            paired = paired.drop_vars(coords_to_drop, errors="ignore")
        # InvalidIndexError when time contains duplicate labels. Assign model
        # variables directly in this case instead of aligning duplicate indexes.
        has_dup_time = "time" in obs.coords and bool(pd.Index(obs["time"].values).duplicated().any())
        if has_dup_time:
            result = obs.copy()
            if isinstance(paired, xr.Dataset):
                for var in paired.data_vars:
                    result[var] = paired[var]
            else:
                result[paired.name] = paired
        else:
            result = xr.merge([obs, paired], compat="override")
    else:
        result = paired

    # Xarray transformations and merge do not consistently carry close
    # callbacks. Keep the AXIS regridder reachable until callers close the
    # final paired object or finish computing its lazy data.
    if remap_close is not None:
        result.set_close(remap_close)
    return result


def _pair_dataframe(
    model: xr.Dataset | xr.DataArray,
    obs: pd.DataFrame | t.Any,
    *,
    method: str = "nearest",
    interp_time: bool = False,
    suffix: str = DEFAULT_SUFFIX,
    merge: bool = True,
    **kwargs: t.Any,
) -> pd.DataFrame | t.Any:
    """Pair xarray model with pandas or dask DataFrame observations."""
    # Ensure time column exists
    if "time" not in obs.columns:
        raise AttributeError("Could not detect 'time' column in observation DataFrame.")

    # Detect spatial columns in DataFrame using accessor
    lat_da = obs.monet.lat
    lon_da = obs.monet.lon

    if lat_da is None or lon_da is None:
        raise AttributeError(
            f"Could not detect latitude and longitude columns in observation DataFrame. Found: {list(obs.columns)}"
        )

    lat_col = lat_da.name
    lon_col = lon_da.name

    # Extract unique locations to minimize remapping work
    loc_cols = [lat_col, lon_col]
    if "siteid" in obs.columns:
        loc_cols.append("siteid")

    unique_locs = obs[loc_cols].drop_duplicates()

    # Convert unique locations to xarray (lazily if obs is dask)
    if has_dask_df and isinstance(obs, dd.DataFrame):
        # AXIS requires eager coordinate arrays to build meshes and weights.
        # We compute only the unique locations (usually small).
        unique_locs_p = unique_locs.compute()
    else:
        unique_locs_p = unique_locs

    # Convert to xarray point Dataset
    from ..accessors.pandas_accessor import MONETAccessorPandas

    # Convert Arrow strings to objects in unique_locs_p to avoid Dask/Xarray issues later
    for col in unique_locs_p.columns:
        if pd.api.types.is_string_dtype(unique_locs_p[col]) and not pd.api.types.is_numeric_dtype(unique_locs_p[col]):
            unique_locs_p[col] = np.asarray(unique_locs_p[col], dtype=object)

    point_ds = MONETAccessorPandas(unique_locs_p)._df_to_da()
    if "siteid" in unique_locs_p.columns:
        # Add siteid as a coordinate so it is preserved during remap and conversion back to DF
        point_ds = point_ds.assign_coords(siteid=(("x"), unique_locs_p.siteid.values))

    # Remap model to points
    paired_da = point_ds.monet.remap(model, method=method, **kwargs)

    # Ensure siteid is preserved in coordinates for the join
    if "siteid" in point_ds.coords:
        if "x" in paired_da.dims:
            paired_da = paired_da.assign_coords(siteid=(("x"), point_ds.siteid.data))

    # Time interpolation if requested
    if interp_time:
        obs_times = obs.time.drop_duplicates()
        if has_dask_df and isinstance(obs, dd.DataFrame):
            obs_times = obs_times.compute()
        paired_da = paired_da.interp(time=obs_times)

    # Convert paired_da to DataFrame, matching laziness of model/paired_da
    if isinstance(paired_da, xr.DataArray):
        paired_da_ds = paired_da.to_dataset()
    else:
        paired_da_ds = paired_da

    # Ensure all strings are object dtype to avoid Dask/Arrow issues during conversion
    for var in paired_da_ds.variables:
        if pd.api.types.is_string_dtype(paired_da_ds[var]) and not pd.api.types.is_numeric_dtype(paired_da_ds[var]):
            paired_da_ds[var] = paired_da_ds[var].astype(object)

    if paired_da.chunks and has_dask_df:
        paired_df = paired_da_ds.to_dask_dataframe().reset_index()
    else:
        paired_df = paired_da_ds.to_dataframe().reset_index()

    # Clean up dimensions from conversion
    cols_to_drop = [c for c in ["x", "y", "z", "latitude", "longitude"] if c in paired_df.columns]
    paired_df = paired_df.drop(columns=cols_to_drop)

    # Ensure no Arrow-backed strings remain in paired_df before merging
    if has_dask_df and isinstance(paired_df, dd.DataFrame):
        # We can't easily iterate and convert columns in dask.dataframe eagerly,
        # but the previous conversions should have prevented them from getting into paired_da_ds.
        pass
    else:
        for col in paired_df.columns:
            if pd.api.types.is_string_dtype(paired_df[col]) and not pd.api.types.is_numeric_dtype(paired_df[col]):
                paired_df[col] = np.asarray(paired_df[col], dtype=object)

    # Handle suffixes and variable names
    if isinstance(model, xr.DataArray):
        model_vars = [model.name or "model_data"]
        # If the DataArray was nameless, it will have the default name in the DataFrame
        if model.name is None and "model_data" in paired_df.columns:
            pass  # already named model_data
    else:
        model_vars = list(model.data_vars)

    for var in model_vars:
        if var in obs.columns:
            paired_df = paired_df.rename(columns={var: var + suffix})

    if merge:
        # Perform join
        join_on = ["time"]
        if "siteid" in obs.columns:
            join_on.append("siteid")

        # If paired_df is dask, the result must be dask
        if has_dask_df and isinstance(paired_df, dd.DataFrame):
            if not isinstance(obs, dd.DataFrame):
                obs = dd.from_pandas(obs, npartitions=paired_df.npartitions)
            res = obs.merge(paired_df, on=join_on, how="left")
        else:
            # Both are pandas
            res = obs.merge(paired_df, on=join_on, how="left")
    else:
        res = paired_df

    # Provenance (limited for DataFrames, but we can add to attrs if it's pandas)
    if isinstance(res, pd.DataFrame) and hasattr(res, "attrs"):
        from .conventions import update_history

        update_history(res, "Paired with xarray model via monet.pair")

    return res


def combine_da_to_df(
    da: xr.DataArray | xr.Dataset,
    df: pd.DataFrame,
    *,
    merge: bool = True,
    suffix: str | None = None,
    **kwargs: t.Any,
) -> pd.DataFrame:
    """Combine xarray data with point observations in a dataframe.

    Note: This is a backward compatibility wrapper for `monet.pair`.

    Parameters
    ----------
    da : xarray.DataArray or xarray.Dataset
        Gridded data to be interpolated to target points.
    df : pandas.DataFrame
        Point observations.
    merge : bool, default True
        Whether to merge with original DataFrame.
    suffix : str, optional
        Suffix to add to variable names.
    **kwargs : dict
        Passed to `pair`.

    Returns
    -------
    pandas.DataFrame
        Combined DataFrame.
    """
    if suffix is not None:
        kwargs["suffix"] = suffix
    return pair(da, df, merge=merge, **kwargs)  # type: ignore


def combine_da_to_da(
    source: xr.DataArray | xr.Dataset,
    target: xr.DataArray | xr.Dataset,
    *,
    merge: bool = True,
    interp_time: bool = False,
    **kwargs: t.Any,
) -> xr.Dataset | xr.DataArray:
    """Combine gridded data with point observation data in xarray format.

    Note: This is a backward compatibility wrapper. It restores the old behavior
    of expanding 1D coordinates to a 2D meshgrid for compatibility with legacy tests.
    For point-to-point pairing, use `monet.pair`.

    Parameters
    ----------
    source : xarray.DataArray or xarray.Dataset
        Gridded data to interpolate from.
    target : xarray.DataArray or xarray.Dataset
        Target grid or point observation data.
    merge : bool, default True
        Whether to merge.
    interp_time : bool, default False
        Whether to interpolate in time.
    **kwargs : dict
        Additional arguments passed to `resample`.

    Returns
    -------
    xarray.Dataset or xarray.DataArray
        Combined Dataset.
    """
    from .interp_util import lonlat_to_dataset
    from .resample import resample

    # Check for legacy meshgrid expansion (if lat/lon are 1D and share a dimension)
    target_grid = target

    # Direct coordinate detection for expansion to be more robust
    lat_names = ["latitude", "lat", "Latitude", "y"]
    lon_names = ["longitude", "lon", "Longitude", "x"]

    lat_da = None
    for n in lat_names:
        if n in target.coords:
            lat_da = target[n]
            break

    lon_da = None
    for n in lon_names:
        if n in target.coords:
            lon_da = target[n]
            break

    if lat_da is not None and lon_da is not None:
        if lat_da.ndim == 1 and lon_da.ndim == 1 and lat_da.dims == lon_da.dims:
            # Legacy behavior: expand to meshgrid
            target_grid = lonlat_to_dataset(lon_da.values, lat_da.values)

    # Use resample directly instead of pair to avoid point-mode logic in pair
    paired = resample(source, target_grid, **kwargs)

    if interp_time and "time" in target.coords:
        paired = paired.interp(time=target.time)

    if merge:
        # Note: Merging an expanded grid with the original points might lead to
        # unexpected results (broadcasting), but this matches legacy behavior if merge=True was used.
        return xr.merge([target, paired])
    else:
        return paired


def _rename_latlon(ds: xr.Dataset) -> xr.Dataset:
    """Standardize latitude/longitude coordinate names.

    Converts between 'latitude'/'longitude' and 'lat'/'lon' naming conventions.

    Parameters
    ----------
    ds : xarray.Dataset
        Dataset with latitude and longitude coordinates to rename.

    Returns
    -------
    xarray.Dataset
        Dataset with standardized coordinate names.
    """
    if "latitude" in ds.coords:
        return ds.rename({"latitude": "lat", "longitude": "lon"})
    elif "lat" in ds.coords:
        return ds.rename({"lat": "latitude", "lon": "longitude"})
    else:
        return ds


def combine_da_to_df_strat(
    da: xr.DataArray,
    daz: xr.DataArray,
    df: pd.DataFrame,
    **kwargs: t.Any,
) -> pd.DataFrame:
    """Combine vertical profile data and surface observations.

    Parameters
    ----------
    da : xarray.DataArray
        Data to interpolate.
    daz : xarray.DataArray
        Vertical coordinate data array.
    df : pandas.DataFrame
        DataFrame containing surface observations with lat/lon coordinates.
    **kwargs : dict
        Additional arguments passed to regridder.

    Returns
    -------
    pandas.DataFrame
        Combined data frame with interpolated model values at observation points.
    """
    from ..util.interp_util import points_to_dataset
    from ..util.resample import resample

    try:
        if da.shape != daz.shape:
            raise RuntimeError
    except RuntimeError:
        print("da and daz must be of the same shape")
        print("da shape= ", da.shape, "daz shape= ", daz.shape)
        return -1

    target = points_to_dataset(longitude=df.longitude.values, latitude=df.latitude.values)

    da_interped = resample(da, target, **kwargs)  # interpolate fields
    daz_interped = resample(daz, target, **kwargs)

    # Ensure daz_interped and da_interped are xarray.DataArray before using .monet
    if not hasattr(daz_interped, "monet"):
        daz_interped = xr.DataArray(daz_interped)
    if not hasattr(da_interped, "monet"):
        da_interped = xr.DataArray(da_interped)

    # sort aircraft target altitudes and do vertical interpolation via pytspack
    from pytspack import interpolate_vertical

    altitude_levels = sorted(df["altitude"])
    level_dim = da_interped.dims[1] if da_interped.ndim > 1 else da_interped.dims[0]
    daz_interped_xyz = interpolate_vertical(daz_interped, altitude_levels, level_dim=level_dim)
    da_interped_xyz = interpolate_vertical(da_interped, altitude_levels, level_dim=level_dim)
    da_interped_xyz.name = da.name
    daz_interped_xyz.name = "altitude"
    df_interped_xyz = da_interped_xyz.to_dataframe().reset_index()
    dfz_interped_xyz = daz_interped_xyz.to_dataframe().reset_index()

    df_interped_xyz.insert(0, "altitude", dfz_interped_xyz["altitude"], allow_duplicates=True)

    cols = Series(df_interped_xyz.columns)
    drop_cols = cols.loc[cols.isin(["x", "y", "z"])]
    df_interped_xyz.drop(drop_cols, axis=1, inplace=True)
    if da.name in df.columns:
        df_interped_xyz.rename(columns={da.name: da.name + "_new"}, inplace=True)
        print(df_interped_xyz.keys())

    final_df = merge_asof(
        df,
        df_interped_xyz,
        by=["latitude", "longitude", "altitude"],
        on="time",
        direction="nearest",
    )
    return final_df


def combine_da_to_height_profile(da, dset, *, radius_of_influence=12e3):
    """This function will combine an xarray.DataArray to a 2d dataset with
    dimensions (time,z)

    Parameters
    ----------
    da : xarray.DataArray
    dset : xarray.Dataset
        Dataset containing vertical profile observations
    radius_of_influence : float, optional
        Search radius for nearest neighbor interpolation in meters.
        Default is 12km.

    Returns
    -------
    xarray.Dataset
        Combined dataset with interpolated model values at observation heights
    """
    # from ..util.interp_util import nearest_point_swathdefinition
    lon, lat = dset.longitude, dset.latitude
    # target_grid = nearest_point_swathdefinition(longitude=lon, latitude=lat)
    da_interped = da.monet.nearest_latlon(lon=lon, lat=lat, radius_of_influence=radius_of_influence)

    # FIXME: interp to height here

    dset[da.name] = da_interped

    return dset


def combine_grid_to_point_esmf(grid_data, point_df, method="bilinear", locstream_kwargs=None, regrid_kwargs=None):
    """Combine gridded data with point observations using ESMF LocStream.

    Deprecated as ESMF dependency is removed.
    """
    raise NotImplementedError("This function relies on ESMF which has been removed.")
