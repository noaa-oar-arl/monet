"""Build and vendor the simplified global region masks.

Builds one raster per set so the common path needs no geopandas/rasterio:

    glb         the whole globe, one region (GLB)
    glb_zonal   latitude bands that partition the globe
    glb_marine  ocean basins
    glb_domain  named forecast domains (PNA, CAM, NSA)

Run from the monet repository root::

    python -m monet.util._build_glb_mask
"""

from __future__ import annotations

import os

from monet.util.mask import PACKAGE_MASK_DIR, MaskBuilder, RegionDefinitions

RESOLUTION = 0.05
SETS = ("glb", "glb_zonal", "glb_marine", "glb_domain")


def main() -> None:
    """Build every global region mask into the package data directory."""
    builder = MaskBuilder(resolution=RESOLUTION)
    for set_name in SETS:
        output = os.path.join(PACKAGE_MASK_DIR, f"{set_name}_{RESOLUTION}.npz")
        regions = RegionDefinitions.get_global_regions(set_name)
        print(f"{set_name}: {len(regions)} polygons, regions={sorted(set(regions['region']))}")
        builder.build(regions, output, "region")
        print(f"  wrote {output} ({os.path.getsize(output) / 1024:.0f} KiB)")


if __name__ == "__main__":
    main()
