import numpy as np
import pytest

from monet.util.mask import RegionDefinitions, get_mask, list_regions, resolve_regions


def test_ar6_mask_is_packaged_and_queries_expected_regions(monkeypatch):
    def fail_download(*args, **kwargs):
        pytest.fail("The default AR6 mask should load from package data.")

    monkeypatch.setattr(RegionDefinitions, "download_ipcc_ar6", fail_download)
    mask = get_mask("ipcc_ar6")
    assert mask.region_names == list_regions("ipcc_ar6")
    assert len(mask.region_names) == 58
    lat = np.array([40.7, 40.8])
    lon = np.array([-111.9, -74.0])
    np.testing.assert_array_equal(mask.query(lat, lon), ["WNA", "ENA"])
    assert [mask.region_map[i] for i in mask.region_ids(["WNA", "ENA"])] == ["WNA", "ENA"]


def test_resolve_region_subset_and_unknown_names():
    assert resolve_regions("ipcc_ar6", ["WNA", "ENA"]) == ["ENA", "WNA"]
    assert resolve_regions("ncep_conus", "all") == ["CONUS"]
    with pytest.raises(KeyError, match="no region"):
        resolve_regions("ipcc_ar6", "NOT_A_REGION")
