"""Verify the simplified global region masks geographically and structurally.

Two things are checked for each mask:

1. GEOGRAPHY -- does a known city resolve to the domain it should?
2. STRUCTURE -- is the set what verification needs it to be? Specifically the
   zonal set must be a true partition (no overlap, no gaps), because that is
   what makes per-band sample counts reconcile with the global total.

Run from the monet repository root::

    python scripts/check_glb_mask.py
"""

from __future__ import annotations

import sys

import numpy as np

from monet.util.mask import get_mask, is_global_region, list_regions, resolve_regions

# (set, label, lat, lon, expected region). Each expectation is the single
# correct answer WITHIN that set, so no precedence is being tested.
CASES = [
    # --- glb: everything is GLB -----------------------------------------
    ("glb", "Anywhere", 47.6, -122.3, "GLB"),
    ("glb", "South pole", -89.0, 10.0, "GLB"),
    # --- glb_zonal: a partition, so every point has exactly one band -----
    ("glb_zonal", "Utqiagvik", 71.3, -156.8, "N60"),
    ("glb_zonal", "Tromso", 69.6, 18.9, "N60"),
    ("glb_zonal", "Seattle", 47.6, -122.3, "NHX"),
    ("glb_zonal", "Tokyo", 35.7, 139.7, "NHX"),
    ("glb_zonal", "Madrid", 40.4, -3.7, "NHX"),
    ("glb_zonal", "Nairobi", -1.3, 36.8, "TRO"),
    ("glb_zonal", "Singapore", 1.3, 103.8, "TRO"),
    ("glb_zonal", "Sydney", -33.9, 151.2, "SHX"),
    ("glb_zonal", "McMurdo", -77.8, 166.7, "S60"),
    # --- glb_marine: ocean basins only ----------------------------------
    ("glb_marine", "Honolulu", 21.3, -157.9, "NPO"),
    ("glb_marine", "Midway", 28.2, -177.4, "NPO"),
    ("glb_marine", "Bermuda", 32.3, -64.8, "NAO"),
    ("glb_marine", "Ascension", -7.9, -14.4, "SAO"),
    ("glb_marine", "Tahiti", -17.6, -149.6, "SPO"),
    # --- glb_domain: named forecast domains -----------------------------
    ("glb_domain", "Seattle", 47.6, -122.3, "PNA"),
    ("glb_domain", "Honolulu", 21.3, -157.9, "PNA"),
    ("glb_domain", "San Jose CR", 9.9, -84.1, "CAM"),
    ("glb_domain", "Bogota", 4.7, -74.1, "NSA"),
]

EXPECTED_REGIONS = {
    "glb": ["GLB"],
    "glb_zonal": ["N60", "NHX", "S60", "SHX", "TRO"],
    "glb_marine": ["NAO", "NPO", "SAO", "SPO"],
    "glb_domain": ["CAM", "NSA", "PNA"],
}


def _query(mask, lat: float, lon: float) -> str:
    """Resolve one point to a region label ('' when unlabelled)."""
    value = mask.query(np.array([lat]), np.array([lon]))[0]
    return "" if value is None else str(value)


def main() -> int:
    """Run geography and structure checks for every global mask."""
    failures: list[str] = []

    for set_name, expected in EXPECTED_REGIONS.items():
        got = list_regions(set_name)
        ok = got == expected
        print(f"[{'OK  ' if ok else 'FAIL'}] {set_name:11s} regions={got}")
        if not ok:
            failures.append(f"{set_name}: regions {got} != {expected}")

    print()
    for set_name, label, lat, lon, expected in CASES:
        got = _query(get_mask(set_name), lat, lon)
        ok = got == expected
        got_label = got or "-"
        print(
            f"[{'OK  ' if ok else 'FAIL'}] {set_name:11s} {label:12s} ({lat:6.1f},{lon:7.1f}) -> {got_label:6s} (expect {expected})"
        )
        if not ok:
            failures.append(f"{set_name}/{label}: got {got_label}, expected {expected}")

    # --- structural guarantees ------------------------------------------
    print()

    # glb must label every cell: it is the "no filter" case.
    glb = get_mask("glb")
    unlabelled = int(np.count_nonzero(glb.mask == 0))
    print(f"[{'OK  ' if unlabelled == 0 else 'FAIL'}] glb fully labelled ({unlabelled} unlabelled cells)")
    if unlabelled:
        failures.append(f"glb has {unlabelled} unlabelled cells")

    # The zonal set must PARTITION: every cell labelled exactly once. This is
    # what makes per-band tables additive, so a gap or an overlap is a real
    # defect rather than a cosmetic one.
    zonal = get_mask("glb_zonal")
    zonal_unlabelled = int(np.count_nonzero(zonal.mask == 0))
    print(f"[{'OK  ' if zonal_unlabelled == 0 else 'FAIL'}] glb_zonal partitions the globe ({zonal_unlabelled} gaps)")
    if zonal_unlabelled:
        failures.append(f"glb_zonal leaves {zonal_unlabelled} cells unlabelled (not a partition)")

    # Marine and domain sets are NOT partitions -- they are deliberately
    # sparse -- but they must not claim cells outside their stated extents.
    for set_name in ("glb_marine", "glb_domain"):
        mask = get_mask(set_name)
        labelled = int(np.count_nonzero(mask.mask != 0))
        fraction = 100.0 * labelled / mask.mask.size
        print(f"[{'OK  ' if 0 < fraction < 60 else 'FAIL'}] {set_name} is a sparse decomposition ({fraction:.1f}% labelled)")
        if not (0 < fraction < 60):
            failures.append(f"{set_name} labels {fraction:.1f}% of cells, expected a sparse subset")

    # GLB is a region of the glb mask, not a member of a decomposition set.
    print()
    glb_is_region = is_global_region("GLB")
    in_zonal = "GLB" in list_regions("glb_zonal")
    print(f"[{'OK  ' if glb_is_region and not in_zonal else 'FAIL'}] GLB is the glb region and absent from glb_zonal")
    if not (glb_is_region and not in_zonal):
        failures.append("GLB handling is inconsistent between masks")

    print(f"[OK  ] resolve_regions('glb','all') = {resolve_regions('glb', 'all')}")

    print()
    if failures:
        print(f"FAILURES ({len(failures)}):")
        for item in failures:
            print(f"  - {item}")
        return 1
    print("Global masks verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
