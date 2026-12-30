"""Road connectivity: turn fused map features into a routable graph.

* ROAD_GEOMETRY features (polylines confirmed by several vehicles) become edges;
  their endpoints are snapped together into shared nodes (intersections), which
  is what gives the map *connectivity*.
* Live features are attached to the edge they lie on: closures (edge CLOSED or
  POSSIBLY_CLOSED), hazards (obstacles, construction, potholes), the speed limit,
  and lane-level information (lane count, lane markings by lane index).
* ``shortest_path`` is how a consuming vehicle uses the map: it routes around
  closures as soon as the delta arrives.

Production: the graph is materialised per tile by the tile builder (and in a
routing engine); here it is derived on demand from the same features.
"""
from __future__ import annotations

import heapq
from typing import Any, Dict, Iterable, List, Optional, Tuple

from .geo import haversine_m, point_to_polyline_m, polyline_length_m

SNAP_M = 12.0             # endpoints closer than this are the same intersection
ATTACH_M = 25.0           # a point feature this close to a road belongs to it
PROVISIONAL_PENALTY = 5.0  # route around unconfirmed closures unless no alternative
HAZARD_TYPES = ("OBSTACLE", "CONSTRUCTION_ZONE", "POTHOLE")


def build_graph(features: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    feats = [f for f in features if f["status"] != "RETIRED"]
    roads = [f for f in feats if f["type"] == "ROAD_GEOMETRY" and f.get("geometry")]
    nodes: List[Dict[str, Any]] = []

    def node_for(pt) -> str:
        for n in nodes:
            if haversine_m(n["lat"], n["lon"], pt[0], pt[1]) <= SNAP_M:
                return n["node_id"]
        nodes.append({"node_id": f"n{len(nodes) + 1}", "lat": pt[0], "lon": pt[1]})
        return nodes[-1]["node_id"]

    def near(f, line, gate=ATTACH_M) -> bool:
        return point_to_polyline_m(f["lat"], f["lon"], line) <= gate

    edges = []
    for r in sorted(roads, key=lambda f: f["feature_id"]):
        line = [tuple(p) for p in r["geometry"]]
        closures = [c for c in feats if c["type"] == "ROAD_CLOSURE" and near(c, line)]
        if any(c["status"] == "CONFIRMED" for c in closures):
            status = "CLOSED"
        elif closures:
            status = "POSSIBLY_CLOSED"
        else:
            status = "OPEN"
        signs = sorted(((point_to_polyline_m(s["lat"], s["lon"], line), s["feature_id"], s)
                        for s in feats if s["type"] == "SPEED_LIMIT" and near(s, line)),
                       key=lambda t: t[:2])
        markings = [m for m in feats if m["type"] == "LANE_MARKING" and near(m, line)]
        edges.append({
            "edge_id": r["feature_id"],
            "from": node_for(line[0]), "to": node_for(line[-1]),
            "length_m": round(polyline_length_m(line), 1),
            "geometry": r["geometry"],
            "oneway": r["attributes"].get("oneway") == "true",
            "lanes": int(r["attributes"]["lanes"]) if r["attributes"].get("lanes", "").isdigit()
            else None,
            "status": status,
            "closures": [c["feature_id"] for c in closures],
            "hazards": [{"feature_id": h["feature_id"], "type": h["type"], "status": h["status"]}
                        for h in feats if h["type"] in HAZARD_TYPES and near(h, line)],
            "speed_limit": signs[0][2]["attributes"].get("value") if signs else None,
            "lane_markings": sorted(
                ({"lane_index": m["attributes"].get("lane_index"),
                  "style": m["attributes"].get("style"), "feature_id": m["feature_id"]}
                 for m in markings), key=lambda d: d["feature_id"]),
            "confidence": r["confidence"],
        })

    adjacency: Dict[str, List[Dict[str, Any]]] = {n["node_id"]: [] for n in nodes}
    for e in edges:
        if e["status"] == "CLOSED":
            continue
        cost = e["length_m"] * (PROVISIONAL_PENALTY if e["status"] == "POSSIBLY_CLOSED" else 1)
        adjacency[e["from"]].append({"to": e["to"], "edge_id": e["edge_id"], "cost": cost})
        if not e["oneway"]:
            adjacency[e["to"]].append({"to": e["from"], "edge_id": e["edge_id"], "cost": cost})
    return {"nodes": nodes, "edges": edges, "adjacency": adjacency}


def nearest_node(graph: Dict[str, Any], lat: float, lon: float) -> Optional[str]:
    best = min(graph["nodes"], key=lambda n: haversine_m(n["lat"], n["lon"], lat, lon),
               default=None)
    return best["node_id"] if best else None


def shortest_path(graph: Dict[str, Any], src: str, dst: str) -> Optional[Dict[str, Any]]:
    """Dijkstra over open edges. Returns {"nodes", "edges", "cost_m"} or None."""
    dist: Dict[str, float] = {src: 0.0}
    prev: Dict[str, Tuple[str, str]] = {}
    heap = [(0.0, src)]
    while heap:
        d, u = heapq.heappop(heap)
        if u == dst:
            break
        if d > dist.get(u, float("inf")):
            continue
        for e in graph["adjacency"].get(u, []):
            nd = d + e["cost"]
            if nd < dist.get(e["to"], float("inf")):
                dist[e["to"]] = nd
                prev[e["to"]] = (u, e["edge_id"])
                heapq.heappush(heap, (nd, e["to"]))
    if dst not in dist:
        return None
    path_nodes, path_edges, cur = [dst], [], dst
    while cur != src:
        cur, edge = prev[cur]
        path_nodes.append(cur)
        path_edges.append(edge)
    return {"nodes": path_nodes[::-1], "edges": path_edges[::-1], "cost_m": round(dist[dst], 1)}
