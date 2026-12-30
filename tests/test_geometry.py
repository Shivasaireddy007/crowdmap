"""Road geometry, connectivity and lane-level information."""
from fastapi.testclient import TestClient

from crowdmap.api import create_app
from crowdmap.auth import Principal
from crowdmap.geo import haversine_m, offset, resample
from crowdmap.policy import FeatureType as T
from crowdmap.roadgraph import build_graph, nearest_node, shortest_path
from crowdmap.simulator import CENTER

A, B = CENTER, offset(*CENTER, 0, 240)
C, D = offset(*CENTER, 150, 0), offset(*CENTER, 150, 240)
NOISE = [1.5, -2.0, 0.5, -1.0, 2.5]


def line(p, q, lateral=0.0, n=5):
    return [offset(p[0] + (q[0] - p[0]) * k / (n - 1), p[1] + (q[1] - p[1]) * k / (n - 1),
                   lateral, lateral) for k in range(n)]


def trace_road(h, p, q, vehicles=5, attrs=None, start=0):
    for k in range(vehicles):
        h.at(start + k * 30)
        g = line(p, q, NOISE[k % 5])
        h.send(h.obs(f"m{k}", T.ROAD_GEOMETRY, *g[0], geometry=g[::-1] if k % 2 else g,
                     attributes=attrs or {"lanes": "1"}))


def build_network(h):
    for i, (p, q, lanes) in enumerate([(A, B, "2"), (A, C, "1"), (C, D, "1"), (D, B, "1")]):
        trace_road(h, p, q, attrs={"lanes": lanes}, start=i * 600)


def graph(h):
    return build_graph(h.features())


def test_polyline_fused_across_vehicles_and_directions(h):
    trace_road(h, A, B)
    [road] = h.features(T.ROAD_GEOMETRY)
    assert road["status"] == "CONFIRMED" and road["lifecycle"] == "PERMANENT"
    truth = resample(line(A, B))
    err = max(haversine_m(*p, *q) for p, q in zip(truth, road["geometry"]))
    assert err < 2.5                    # noise of up to 2.5 m averaged out


def test_road_geometry_needs_five_vehicles(h):
    trace_road(h, A, B, vehicles=4)
    assert h.features(T.ROAD_GEOMETRY) == []
    trace_road(h, A, B, vehicles=5)
    assert len(h.features(T.ROAD_GEOMETRY)) == 1


def test_parallel_road_is_a_separate_feature(h):
    trace_road(h, A, B)
    trace_road(h, offset(*A, 40, 0), offset(*B, 40, 0), start=600)
    assert len(h.features(T.ROAD_GEOMETRY)) == 2


def test_road_geometry_without_polyline_rejected(h):
    ack, _ = h.send(h.obs("v1", T.ROAD_GEOMETRY, *A))
    assert ack.rejected[0].reason == "geometry_required"


def test_connectivity_shared_intersections(h):
    build_network(h)
    g = graph(h)
    assert len(g["edges"]) == 4 and len(g["nodes"]) == 4      # A, B, C, D
    degree = {n["node_id"]: len(g["adjacency"][n["node_id"]]) for n in g["nodes"]}
    assert sorted(degree.values()) == [2, 2, 2, 2]


def test_closure_blocks_edge_and_vehicle_reroutes(h):
    build_network(h)
    a, b = nearest_node(graph(h), *A), nearest_node(graph(h), *B)
    assert shortest_path(graph(h), a, b)["cost_m"] < 260          # direct main road

    closure = offset(*CENTER, 0, 120)
    h.at(3600)
    h.send(h.obs("v1", T.ROAD_CLOSURE, *closure))
    main = [e for e in graph(h)["edges"] if e["lanes"] == 2][0]
    assert main["status"] == "POSSIBLY_CLOSED"
    assert 500 < shortest_path(graph(h), a, b)["cost_m"] < 560     # detour preferred

    h.send(h.obs("v2", T.ROAD_CLOSURE, *closure))
    g = graph(h)
    assert [e for e in g["edges"] if e["lanes"] == 2][0]["status"] == "CLOSED"
    assert all(x["edge_id"] != main["edge_id"] for adj in g["adjacency"].values() for x in adj)


def test_no_route_when_all_paths_closed(h):
    trace_road(h, A, B)
    h.at(3600)
    for v in ("v1", "v2"):
        h.send(h.obs(v, T.ROAD_CLOSURE, *offset(*CENTER, 0, 120)))
    g = graph(h)
    assert shortest_path(g, nearest_node(g, *A), nearest_node(g, *B)) is None


def test_oneway_respected(h):
    trace_road(h, A, B, attrs={"lanes": "1", "oneway": "true"})
    g = graph(h)
    e = g["edges"][0]
    assert shortest_path(g, e["from"], e["to"]) is not None
    assert shortest_path(g, e["to"], e["from"]) is None


def test_speed_limit_and_lane_markings_attached_to_road(h):
    trace_road(h, A, B, attrs={"lanes": "2"})
    for k, v in enumerate("abc"):
        h.at(3600 + k * 30)
        h.send(h.obs(v, T.SPEED_LIMIT, *offset(*CENTER, 3, 100), attributes={"value": "40"}))
        h.send(h.obs(v + "l", T.LANE_MARKING, *A, geometry=line(A, B, 1.8),
                     lane_index=1, attributes={"style": "solid"}))
    [e] = graph(h)["edges"]
    assert e["speed_limit"] == "40" and e["lanes"] == 2
    assert [(m["lane_index"], m["style"]) for m in e["lane_markings"]] == [("1", "solid")]


def test_lane_index_keeps_lanes_apart(h):
    for k, v in enumerate("abc"):
        h.at(k * 30)
        for lane in (0, 1):
            h.send(h.obs(f"{v}{lane}", T.LANE_MARKING, *A, geometry=line(A, B, lane * 3.5),
                         lane_index=lane, attributes={"style": "dashed"}))
    lanes = sorted(f["attributes"]["lane_index"] for f in h.features(T.LANE_MARKING))
    assert lanes == ["0", "1"]


def test_graph_and_route_api(h):
    build_network(h)
    client = TestClient(create_app(h.pipe, background=False))
    hdr = {"Authorization": f"Bearer {h.pipe.auth.issue('v9')}"}
    bbox = f"{CENTER[1] - .01},{CENTER[0] - .01},{CENTER[1] + .01},{CENTER[0] + .01}"
    g = client.get(f"/v1/graph?bbox={bbox}", headers=hdr).json()
    assert len(g["edges"]) == 4
    r = client.get(f"/v1/route?bbox={bbox}&from={A[0]},{A[1]}&to={B[0]},{B[1]}",
                   headers=hdr)
    assert r.status_code == 200 and r.json()["cost_m"] < 260
    h.pipe.ingest([h.obs("x", T.ROAD_CLOSURE, *offset(*CENTER, 0, 120))], Principal("x"))
    h.pipe.pump()
    r = client.get(f"/v1/route?bbox={bbox}&from={A[0]},{A[1]}&to={B[0]},{B[1]}", headers=hdr)
    assert r.json()["cost_m"] > 500
