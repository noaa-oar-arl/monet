"""Tests for the simplified global region masks (`glb`, `glb_zonal`, ...).

The sets are split by purpose so that no single set mixes a globe-covering
domain with sub-domains: a one-label-per-cell raster cannot express that
without arbitrary precedence. These tests pin both the geography and the
structural guarantees that verification relies on.
"""

import numpy as np
import pytest

from monet.util.mask import (
    GLOBAL_MARINE_BASINS,
    GLOBAL_NAMED_DOMAINS,
    GLOBAL_REGION_SETS,
    get_mask,
    is_global_region,
    list_regions,
    resolve_regions,
)

pytest.importorskip("geopandas")
pytest.importorskip("rasterio")


def _region(mask_name: str, lat: float, lon: float) -> str:
    """Resolve one point to its region label ('' when unlabelled)."""
    value = get_mask(mask_name).query(np.array([lat]), np.array([lon]))[0]
    return "" if value is None else str(value)


def test_region_sets_are_disjoint_within_themselves():
    """No set may contain two domains that share area.

    This is the whole reason for splitting the sets: overlap inside a set can
    only be resolved by precedence, which silently hides a mask defect.
    """
    for set_name, regions in GLOBAL_REGION_SETS.items():
        boxes = []
        for label, (lon_min, lon_max, lat_min, lat_max) in regions.items():
            boxes.append((label, lon_min, lon_max, lat_min, lat_max))
        for i, (name_a, alon0, alon1, alat0, alat1) in enumerate(boxes):
            for name_b, blon0, blon1, blat0, blat1 in boxes[i + 1 :]:
                lon_overlap = alon0 < blon1 and blon0 < alon1
                lat_overlap = alat0 < blat1 and blat0 < alat1
                assert not (lon_overlap and lat_overlap), f"{set_name}: {name_a} and {name_b} overlap"


def test_glb_is_one_region_covering_everything():
    """The whole globe is its own mask, not a member of a decomposition set."""
    assert list_regions("glb") == ["GLB"]
    assert resolve_regions("glb", "all") == ["GLB"]
    assert is_global_region("GLB")
    # Every sampled point, including the poles, resolves to GLB.
    for lat, lon in [(0.0, 0.0), (89.0, 179.0), (-89.0, -179.0), (47.6, -122.3)]:
        assert _region("glb", lat, lon) == "GLB"


def test_zonal_set_is_a_partition():
    """Latitude bands must tile the globe: additivity depends on it.

    No gaps and no overlaps, so per-band sample counts reconcile with the
    global total.
    """
    mask = get_mask("glb_zonal")
    unlabelled = int(np.count_nonzero(mask.mask == 0))
    assert unlabelled == 0, f"{unlabelled} cells carry no band, so the set is not a partition"

    # Each band's coverage should sum to the full grid.
    total = mask.mask.size
    covered = sum(int(np.count_nonzero(mask.mask == region_id)) for region_id in mask.region_map)
    assert covered == total


def test_zonal_band_boundaries():
    """Bands resolve at their stated latitudes."""
    assert _region("glb_zonal", 71.3, -156.8) == "N60"  # Arctic
    assert _region("glb_zonal", 45.0, 10.0) == "NHX"
    assert _region("glb_zonal", 0.0, 20.0) == "TRO"
    assert _region("glb_zonal", -45.0, 10.0) == "SHX"
    assert _region("glb_zonal", -77.8, 166.7) == "S60"  # Antarctic


def test_marine_basins_resolve_known_water():
    """Ocean basins resolve ocean points and stay sparse."""
    assert _region("glb_marine", 21.3, -157.9) == "NPO"  # Honolulu
    assert _region("glb_marine", 32.3, -64.8) == "NAO"  # Bermuda
    assert _region("glb_marine", -7.9, -14.4) == "SAO"  # Ascension
    assert _region("glb_marine", -17.6, -149.6) == "SPO"  # Tahiti

    mask = get_mask("glb_marine")
    labelled = int(np.count_nonzero(mask.mask != 0))
    assert 0 < labelled < mask.mask.size * 0.6, "basins should cover well under half the grid"


def test_named_domains_resolve():
    """Named forecast domains resolve their own areas."""
    assert _region("glb_domain", 47.6, -122.3) == "PNA"  # Seattle
    assert _region("glb_domain", 9.9, -84.1) == "CAM"  # San Jose CR
    assert _region("glb_domain", 4.7, -74.1) == "NSA"  # Bogota


def test_pna_is_not_in_the_marine_set():
    """PNA spans 180-320E, which reaches into the North Atlantic basin.

    Keeping it out of the marine set is what avoids that collision, so this
    asserts the design rather than an accident.
    """
    assert "PNA" in GLOBAL_NAMED_DOMAINS
    assert "PNA" not in GLOBAL_MARINE_BASINS
    assert set(list_regions("glb_marine")) == {"NPO", "SPO", "NAO", "SAO"}


def test_is_global_region_recognises_aliases():
    """GLB and its spellings mean "no region filter"; band names do not."""
    for name in ("GLB", "glb", "GLOBAL", " Earth "):
        assert is_global_region(name)
    for name in ("NHX", "TRO", "WNA"):
        assert not is_global_region(name)


def test_unknown_set_name_names_the_valid_options():
    """A misspelled set fails with the available names."""
    from monet.util.mask import RegionDefinitions

    with pytest.raises(ValueError, match="glb_zonal"):
        RegionDefinitions.get_global_regions("not_a_set")
