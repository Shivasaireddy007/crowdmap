"""Geospatial helpers: Web-Mercator tiles (the unit of sharding) and distances."""
from __future__ import annotations

import math
from typing import Iterator, Tuple

TILE_ZOOM = 15
EARTH_RADIUS_M = 6_371_000.0


def tile_xy(lat: float, lon: float, zoom: int = TILE_ZOOM) -> Tuple[int, int]:
    lat = max(min(lat, 85.05112878), -85.05112878)
    n = 2 ** zoom
    x = int((lon + 180.0) / 360.0 * n)
    lat_r = math.radians(lat)
    y = int((1.0 - math.asinh(math.tan(lat_r)) / math.pi) / 2.0 * n)
    return min(max(x, 0), n - 1), min(max(y, 0), n - 1)


def tile_id(lat: float, lon: float, zoom: int = TILE_ZOOM) -> str:
    x, y = tile_xy(lat, lon, zoom)
    return f"{zoom}/{x}/{y}"


def tiles_in_bbox(min_lon: float, min_lat: float, max_lon: float, max_lat: float,
                  zoom: int = TILE_ZOOM) -> Iterator[str]:
    x0, y1 = tile_xy(min_lat, min_lon, zoom)
    x1, y0 = tile_xy(max_lat, max_lon, zoom)
    for x in range(x0, x1 + 1):
        for y in range(y0, y1 + 1):
            yield f"{zoom}/{x}/{y}"


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def heading_diff_deg(a: float, b: float) -> float:
    d = abs(a - b) % 360.0
    return 360.0 - d if d > 180.0 else d


def offset(lat: float, lon: float, north_m: float, east_m: float) -> Tuple[float, float]:
    """Move a point by metres (small-distance approximation; used by the simulator)."""
    dlat = north_m / EARTH_RADIUS_M
    dlon = east_m / (EARTH_RADIUS_M * math.cos(math.radians(lat)))
    return lat + math.degrees(dlat), lon + math.degrees(dlon)
