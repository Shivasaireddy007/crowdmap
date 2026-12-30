"""Geospatial helpers: Web-Mercator tiles (the unit of sharding) and distances."""
from __future__ import annotations

import math
from typing import Iterator, List, Tuple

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


# --------------------------------------------------------------------------- #
# Polylines (road geometry, lane markings). Local equirectangular projection  #
# is accurate to well under 1% over the few hundred metres we compare.        #
# --------------------------------------------------------------------------- #
Polyline = List[Tuple[float, float]]          # [(lat, lon), ...]
RESAMPLE_POINTS = 16


def _to_xy(lat: float, lon: float, lat0: float, lon0: float) -> Tuple[float, float]:
    x = math.radians(lon - lon0) * EARTH_RADIUS_M * math.cos(math.radians(lat0))
    y = math.radians(lat - lat0) * EARTH_RADIUS_M
    return x, y


def polyline_length_m(line: Polyline) -> float:
    return sum(haversine_m(*a, *b) for a, b in zip(line, line[1:]))


def resample(line: Polyline, n: int = RESAMPLE_POINTS) -> Polyline:
    """n points evenly spaced along the line, so lines from different vehicles
    (different vertex counts) can be compared and averaged vertex by vertex."""
    seg = [haversine_m(*a, *b) for a, b in zip(line, line[1:])]
    total = sum(seg)
    if total == 0:
        return [line[0]] * n
    out, i, acc = [], 0, 0.0
    for k in range(n):
        target = total * k / (n - 1)
        while i < len(seg) - 1 and acc + seg[i] < target:
            acc += seg[i]
            i += 1
        f = 0.0 if seg[i] == 0 else min(max((target - acc) / seg[i], 0.0), 1.0)
        (la, lo), (lb, lob) = line[i], line[i + 1]
        out.append((la + (lb - la) * f, lo + (lob - lo) * f))
    return out


def polyline_distance_m(a: Polyline, b: Polyline) -> Tuple[float, bool]:
    """Mean distance between two resampled polylines, trying both directions.
    Returns (distance, reversed) -- vehicles may trace a road in either direction."""
    ra, rb = resample(a), resample(b)
    fwd = sum(haversine_m(*p, *q) for p, q in zip(ra, rb)) / len(ra)
    rev = sum(haversine_m(*p, *q) for p, q in zip(ra, rb[::-1])) / len(ra)
    return (rev, True) if rev < fwd else (fwd, False)


def point_to_polyline_m(lat: float, lon: float, line: Polyline) -> float:
    px, py = 0.0, 0.0
    best = float("inf")
    pts = [_to_xy(la, lo, lat, lon) for la, lo in line]
    for (ax, ay), (bx, by) in zip(pts, pts[1:]):
        dx, dy = bx - ax, by - ay
        L2 = dx * dx + dy * dy
        t = 0.0 if L2 == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / L2))
        cx, cy = ax + t * dx, ay + t * dy
        best = min(best, math.hypot(px - cx, py - cy))
    return best


def midpoint(line: Polyline) -> Tuple[float, float]:
    return resample(line, 3)[1]
