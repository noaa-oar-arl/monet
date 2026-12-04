# IPCC AR6 reference-region mask

`ipcc_ar6_0.05.npz` rasterizes the 58 IPCC WGI reference regions (version 4)
on MONET's 0.05° grid. The source polygons are licensed under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The derived mask
uses the same license.

- [Source GeoJSON](https://github.com/IPCC-WG1/Atlas/blob/ed29da33d38ae767d19caafd4cde06042cbe00f4/reference-regions/IPCC-WGI-reference-regions-v4.geojson)
- [Source license and attribution](https://github.com/IPCC-WG1/Atlas/blob/ed29da33d38ae767d19caafd4cde06042cbe00f4/LICENSE.md)
- Iturbide et al. (2020), [An update of IPCC climate reference regions for subcontinental analysis of climate model data](https://doi.org/10.5194/essd-12-2959-2020).
- Iturbide et al. (2022), [Implementation of FAIR principles in the IPCC and the WGI AR6 Atlas repository](https://doi.org/10.1038/s41597-022-01739-y).
- IPCC (2023), [Atlas, Climate Change 2021 – The Physical Science Basis](https://doi.org/10.1017/9781009157896.021).

To regenerate the mask with `monet[regions]` installed, pass the source
GeoJSON to `geopandas.read_file` and call
`MaskBuilder(resolution=0.05).build(frame, "ipcc_ar6_0.05.npz", "Acronym")`.
