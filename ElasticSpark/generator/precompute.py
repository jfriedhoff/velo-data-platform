"""
Run ONCE. Builds a grid of cells inside the real Antwerp boundary and stores
per-cell features (distance to roads, parks, water, industry, centre) plus the
locations of event venues. Output: antwerp_cells.npz, used by generator.py.

pip install osmnx shapely pyproj
"""
import time

import numpy as np
import osmnx as ox
import shapely
from pyproj import Transformer

CRS = 31370          # Belgian Lambert 72, units = metres
CELL = 10           # grid cell size in metres
PLACE = "Antwerpen, België"
CENTRE = "Groenplaats, Antwerpen, België"
VENUES = [           # candidate locations for concerts / big events
    "Sportpaleis, Antwerpen, België",
    "Groenplaats, Antwerpen, België",
    "Park Spoor Noord, Antwerpen, België",
    "Station Antwerpen-Centraal, België",
    "Stadspark, Antwerpen, België",
    "Het Steen, Antwerpen, België",
]

# Public Overpass servers are sometimes overloaded: retry and switch mirrors.
OVERPASS_URLS = [
    "https://overpass-api.de/api",
    "https://overpass.kumi.systems/api",
    "https://overpass.private.coffee/api",
]
ox.settings.requests_timeout = 600   # the port query is heavy
ox.settings.use_cache = True         # responses are cached in ./cache, reruns are fast
ox.settings.log_console = True       # debug output
ox.settings.overpass_rate_limit = False

to_lambert = Transformer.from_crs(4326, CRS, always_xy=True)


def with_retries(fn, *args, rounds=4, **kwargs):
    wait = 30
    for rnd in range(1, rounds + 1):
        for url in OVERPASS_URLS:            # switch servers without waiting
            ox.settings.overpass_url = url
            try:
                return fn(*args, **kwargs)
            except Exception as exc:
                print(f"  {url} failed ({type(exc).__name__})")
        if rnd < rounds:                     # all servers failed: back off
            print(f"  all servers failed (round {rnd}), retrying in {wait}s...")
            time.sleep(wait)
            wait *= 2
    raise RuntimeError("All Overpass servers failed")

def geocode_lambert(query):
    lat, lon = ox.geocode(query)
    return to_lambert.transform(lon, lat)  # lon first because always_xy=True


# --- 1. Boundary --------------------------------------------------------------
print("Fetching boundary...")
city = ox.geocode_to_gdf(PLACE)
poly_wgs = city.geometry.iloc[0]
poly = city.to_crs(CRS).geometry.iloc[0]
print(f"  area: {poly.area / 1e6:.0f} km² (municipality of Antwerp is about 204 km²)")

# --- 2. Grid of cell centres inside the polygon --------------------------------
shapely.prepare(poly)
minx, miny, maxx, maxy = poly.bounds
X, Y = np.meshgrid(np.arange(minx, maxx, CELL) + CELL / 2,
                   np.arange(miny, maxy, CELL) + CELL / 2)
X, Y = X.ravel(), Y.ravel()
inside = shapely.contains_xy(poly, X, Y)
X, Y = X[inside], Y[inside]
pts = shapely.points(X, Y)
print(f"  {len(X):,} cells of {CELL}x{CELL} m")


# --- 3. Distance features from OpenStreetMap -----------------------------------
def dist_to(tags, label):
    print(f"Distance to {label}...")
    gdf = with_retries(ox.features_from_polygon, poly_wgs, tags=tags)
    gdf = gdf[gdf.geom_type != "Point"].to_crs(CRS)
    tree = shapely.STRtree(gdf.geometry.values)
    idx, d = tree.query_nearest(pts, return_distance=True, all_matches=False)
    out = np.empty(len(pts), dtype=np.float32)
    out[idx[0]] = d                      # distance 0 = inside the feature
    return out


d_road = dist_to({"highway": ["motorway", "motorway_link", "trunk",
                              "trunk_link", "primary"]}, "major roads")
d_park = dist_to({"leisure": ["park", "garden", "nature_reserve"],
                  "landuse": ["forest", "grass", "meadow"]}, "parks")
d_water = dist_to({"natural": "water"}, "water")
d_port = dist_to({"landuse": ["industrial", "port"]}, "industry/port")

# --- 4. Centre and venues (geocoded, no hardcoded coordinates) -----------------
centre = np.array(geocode_lambert(CENTRE))
print(f"Centre (Lambert 72): {centre.round(0)}")
d_centre = np.hypot(X - centre[0], Y - centre[1]).astype(np.float32)

venue_xy, venue_names = [], []
for v in VENUES:
    try:
        venue_xy.append(geocode_lambert(v))
        venue_names.append(v.split(",")[0])
    except Exception as e:
        print(f"  skipping venue {v!r}: {e}")
venue_xy = np.array(venue_xy, dtype=float).reshape(-1, 2)

# --- 5. Lat/lon per cell, so the generator does not need pyproj ----------------
to_wgs = Transformer.from_crs(CRS, 4326, always_xy=True)
lon, lat = to_wgs.transform(X, Y)

# --- 6. Sampling weight: where the bikes are -----------------------------------
weight = np.exp(-d_centre / 3000) + 0.3 * np.exp(-d_road / 300) + 0.02

np.savez_compressed(
    "antwerp_cells.npz",
    x=X, y=Y, lat=lat, lon=lon, cell=CELL, centre=centre,
    d_road=d_road, d_park=d_park, d_water=d_water, d_port=d_port,
    d_centre=d_centre, weight=weight,
    venues_xy=venue_xy, venue_names=np.array(venue_names),
)
print("Saved antwerp_cells.npz")