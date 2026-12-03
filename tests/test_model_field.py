"""Model-role resolution for paired datasets.

``pair`` stores observations under their original name and model values under
``<name>_model``. Reading the bare name for the model role silently compares the
observation against itself, which reports zero error and perfect skill — a
failure that looks like a good forecast. ``resolve_model_field`` makes the role
explicit.
"""

import numpy as np
import xarray as xr

from monet.util.combinetool import DEFAULT_SUFFIX, resolve_model_field


def _paired(model_dims=("model", "time"), with_model_field=True):
    time = np.arange(5)
    obs = np.arange(5.0)
    data = {"temperature": ("time", obs)}
    if with_model_field:
        model = np.stack([obs + 2.0, obs - 1.0])
        if model_dims == ("model", "time"):
            data["temperature_model"] = (("model", "time"), model)
        else:
            data["temperature_model"] = (("time", "model"), model.T)
    return xr.Dataset(data, coords={"time": time, "model": ["a", "b"]})


def test_resolves_to_the_model_suffixed_field():
    """The suffixed field is the model side, whatever name the caller used."""
    paired = _paired()
    assert resolve_model_field(paired, "temperature") == "temperature_model"


def test_keeps_the_name_when_it_already_spans_models():
    """A field carrying the model dimension is unambiguous: keep it."""
    ds = xr.Dataset(
        {"temperature": (("model", "time"), np.zeros((2, 4)))},
        coords={"model": ["a", "b"], "time": np.arange(4)},
    )
    assert resolve_model_field(ds, "temperature") == "temperature"


def test_keeps_the_name_when_no_alternative_exists():
    """Nothing to re-point at: the caller's own missing-variable error applies."""
    ds = xr.Dataset({"temperature": ("time", np.arange(4.0))}, coords={"time": np.arange(4)})
    assert resolve_model_field(ds, "temperature") == "temperature"


def test_resolves_when_the_bare_name_is_absent():
    """Only the suffixed field exists, so that is the model side."""
    ds = xr.Dataset(
        {"temperature_model": (("model", "time"), np.zeros((2, 3)))}, coords={"model": ["a", "b"], "time": np.arange(3)}
    )
    assert resolve_model_field(ds, "temperature") == "temperature_model"


def test_model_dim_none_disables_the_span_check():
    """With no model dimension to check, a present name is returned as-is."""
    ds = xr.Dataset({"temperature": ("time", np.arange(3.0))}, coords={"time": np.arange(3)})
    assert resolve_model_field(ds, "temperature", model_dim=None) == "temperature"


def test_custom_suffix_is_respected():
    """The suffix is a pair() option, so resolution must follow it."""
    ds = xr.Dataset(
        {
            "temperature": ("time", np.arange(3.0)),
            "temperature_forecast": (("model", "time"), np.zeros((2, 3))),
        },
        coords={"model": ["a", "b"], "time": np.arange(3)},
    )
    assert resolve_model_field(ds, "temperature", suffix="_forecast") == "temperature_forecast"


def test_default_suffix_matches_pair_default():
    """The exported constant is the same suffix pair() applies."""
    assert DEFAULT_SUFFIX == "_model"
    assert resolve_model_field(_paired(), "temperature").endswith(DEFAULT_SUFFIX)


def test_non_dataset_and_empty_names_pass_through():
    """Guards the helper against non-dataset input without raising."""
    assert resolve_model_field(None, "temperature") == "temperature"
    assert resolve_model_field(_paired(), "") == ""
    assert resolve_model_field(_paired(), None) is None
