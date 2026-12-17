---
name: mageml-geospatial
description: Works with spatial data with GeoDataFrames, GeoParquet, coordinate systems and spatial joins. Use when data has points, lines or areas, distances or nearest places are needed, or geometries move between blocks.
---

# Spatial data

Install with `uv pip install "mage-ml[geo]"` (geopandas, shapely, pyproj). A block that
returns a GeoDataFrame passes it on as **GeoParquet**: the next block gets a GeoDataFrame
with its geometry and coordinate reference system (CRS).

## Use another skill when

| The task | Skill |
| --- | --- |
| pandas rules the GeoDataFrame inherits | `mageml-pandas` |
| Spatial SQL over large files | `mageml-duckdb` |
| PostGIS tables | `mageml-postgres` |
| Types that change between systems | `mageml-data-types` |
| GeoParquet files on object storage | `mageml-object-storage`, `mageml-data-lake` |

## Make geometries, keep the CRS

```python
import geopandas as gpd
import pandas as pd


@data_loader
def load_stores(*args, **kwargs) -> gpd.GeoDataFrame:
    """Stores as points in WGS 84 (longitude, latitude)."""
    stores = pd.read_parquet('data/geo/stores.parquet')
    return gpd.GeoDataFrame(
        stores,
        geometry=gpd.points_from_xy(stores['longitude'], stores['latitude']),
        crs='EPSG:4326',
    )
```

- **Always set `crs`**: a GeoDataFrame without one can't be measured or joined to another
  correctly, and nothing warns.
- `points_from_xy(x, y)` is (longitude, latitude). Swapped columns put stores in the sea.

## Measure in meters

Degrees aren't distances. Project to a metric CRS for the area, measure, project back:

```python
import geopandas as gpd

METERS = 'EPSG:8908'  # a projected CRS for the region; UTM zones work too


@transformer
def nearest_store(customers: gpd.GeoDataFrame, stores: gpd.GeoDataFrame, *args, **kwargs):
    """Each customer's nearest store, with the distance in km."""
    joined = gpd.sjoin_nearest(
        customers.to_crs(METERS),
        stores[['store_id', 'geometry']].to_crs(METERS),
        how='left',
        distance_col='distance_m',
    )
    joined['distance_km'] = (joined.pop('distance_m') / 1000).round(2)
    return joined.drop(columns=['index_right']).to_crs('EPSG:4326')


@test
def test_crs_is_wgs84(output, *args):
    assert output.crs is not None and output.crs.to_epsg() == 4326, f'CRS is {output.crs}'


@test
def test_every_customer_has_a_store(output, *args):
    assert output['store_id'].notna().all(), f"{output['store_id'].isna().sum()} without a store"
```

| Join | geopandas |
| --- | --- |
| Point in area (customer in district) | `gpd.sjoin(points, areas, predicate='within')` |
| Nearest | `gpd.sjoin_nearest(..., max_distance=..., distance_col=...)` in a metric CRS |
| Within a radius | `buffer(meters)` in a metric CRS, then `sjoin(..., predicate='intersects')` |

## DuckDB for large data

DuckDB's `spatial` extension reads GeoParquet with its CRS and joins with spatial
indexes, out of memory:

```sql
INSTALL spatial; LOAD spatial;
SELECT c.customer_id, d.district
FROM read_parquet('data/geo/customers.parquet') AS c
JOIN read_parquet('data/geo/districts.parquet') AS d
  ON ST_Within(c.geometry, d.geometry);
```

- **`ST_Distance_Sphere` takes latitude first**: with (longitude, latitude) points it
  returns a wrong distance and no error (1.1 km where geopandas measures 1.56 km).
  Wrap points in `ST_FlipCoordinates`, or project and use `ST_Distance` in meters.
- Polars has no geometry type: keep geometries in geopandas or DuckDB, and pass plain
  columns (ids, distances) to Polars blocks (`mageml-polars`).

## Look at it

`mage outputs show <project> <pipeline> <block>` prints geometries as WKT
(`POINT (-84.09 9.93)`); ColumnAtlas shows the other columns (`mageml-analyze-data`).

## Done when

| Claim | Evidence |
| --- | --- |
| Every frame has a CRS | `frame.crs` is set on each GeoDataFrame, and a `@test` asserts the expected EPSG code |
| Distances are in meters | Lengths, areas and buffers are computed in a projected CRS, never in degrees |
| Coordinates are the right way round | A known place (one store, one city) lands where it should: its longitude and latitude are within the expected bounds |
| Joins matched | A `@test` counts the rows the spatial join left without a match |
| The geometry survived the block | `mage outputs show <project> <pipeline> <block>` prints the geometry as WKT |

## Gotchas

- **`to_crs` changes coordinates, `set_crs` only relabels them**: use `set_crs` only when
  the data's CRS was missing, never to convert.
- **Joins need one CRS**: `sjoin` on frames in different CRSs warns and joins wrong.
- **Coordinates round-trip with noise** (`-84.09000000000002`) after projecting: compare
  with a tolerance, not equality, in tests.
- **Databases**: PostGIS geometries load as WKB or text; build the GeoDataFrame with
  `gpd.GeoSeries.from_wkb` and the column's SRID as the CRS (`mageml-postgres`).
