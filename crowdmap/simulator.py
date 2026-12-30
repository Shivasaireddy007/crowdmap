"""Scripted fleet simulation: python -m crowdmap.simulator

Walks one road-closure lifecycle end to end, plus the hard cases: lost acks
(duplicates), GPS jumps, noise, conflicting attributes, offline vehicles with
late data, decay of temporary features, and a permanent sign change.
"""
from __future__ import annotations

import json
from typing import Any, Dict, List

from .geo import offset, tile_id
from .models import FeatureStatus
from .pipeline import Pipeline
from .policy import FeatureType
from .roadgraph import build_graph
from .validation import ServiceArea
from .vehicle import InProcessTransport, VehicleAgent

CENTER = (37.7749, -122.4194)
T0 = 1_800_000_000.0
MIN = 60.0
DAY = 86_400.0


class SimClock:
    def __init__(self, t: float) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t

    def set(self, t: float) -> None:
        self.t = t


def run(verbose: bool = True) -> Dict[str, Any]:
    out: List[str] = []

    def say(msg: str) -> None:
        out.append(msg)
        if verbose:
            print(msg)

    clock = SimClock(T0)
    pipe = Pipeline(clock=clock, service_area=ServiceArea(37.6, -122.6, 37.9, -122.3))
    fleet: Dict[str, VehicleAgent] = {}

    def v(vid: str) -> VehicleAgent:
        if vid not in fleet:
            fleet[vid] = VehicleAgent(vid, InProcessTransport(pipe, vid), clock)
        return fleet[vid]

    def at(minutes: float) -> None:
        clock.set(T0 + minutes * MIN)

    closure = offset(*CENTER, 0, 120)          # 120 m east, on the main road A-B
    sign = offset(*CENTER, 300, 0)             # 300 m north
    pothole = offset(*CENTER, -200, 50)
    obstacle = offset(*CENTER, 0, -250)
    tile = tile_id(*closure)

    # 0. Mapping: road geometry + connectivity + lane-level info, built from
    #    noisy polylines traced by 5 vehicles (some driving the other way).
    A, B = CENTER, offset(*CENTER, 0, 240)
    C, D = offset(*CENTER, 150, 0), offset(*CENTER, 150, 240)
    roads = {"A-B": (A, B, "2"), "A-C": (A, C, "1"), "C-D": (C, D, "1"), "D-B": (D, B, "1")}

    def trace(p, q, lateral_m, reverse):
        pts = [offset(p[0] + (q[0] - p[0]) * k / 4, p[1] + (q[1] - p[1]) * k / 4,
                      lateral_m, lateral_m) for k in range(5)]
        return pts[::-1] if reverse else pts

    for k, (vid, noise) in enumerate([("m1", 1.5), ("m2", -2.0), ("m3", 0.5),
                                      ("m4", -1.0), ("m5", 2.5)]):
        for j, (name, (p, q, lanes)) in enumerate(roads.items()):
            clock.set(T0 - 40 * MIN + (k * 4 + j) * MIN)
            line = trace(p, q, noise, reverse=(k % 2 == 1))
            v(vid).observe(FeatureType.ROAD_GEOMETRY, *line[0], geometry=line,
                           attributes={"lanes": lanes, "name": name})
        clock.set(T0 - 15 * MIN + k * MIN)
        if k < 3:   # lane-level: dashed centre line on the main road (lane 1)
            v(vid).observe(FeatureType.LANE_MARKING, *A, geometry=trace(A, B, noise, False),
                           attributes={"style": "dashed"}, lane_index=1)
        v(vid).flush(); pipe.pump()

    bbox = (CENTER[1] - .01, CENTER[0] - .01, CENTER[1] + .01, CENTER[0] + .01)
    tiles = sorted({tile_id(*p) for p in (A, B, C, D, closure)})

    # A subscribed vehicle that will consume the map updates.
    at(0)
    sub = v("v-sub")
    for t in tiles:
        sub.sync_tile(t)
    pipe.hub.subscribe("v-sub", sub.on_delta, tiles)
    graph = build_graph(sub.features())
    main = [e for e in graph["edges"] if e["length_m"] > 200 and e["lanes"] == 2][0]
    say(f"[t-40m] 5 mapping vehicles traced 4 roads -> graph: {len(graph['nodes'])} intersections, "
        f"{len(graph['edges'])} roads; main road lanes={main['lanes']}, "
        f"lane markings={[(m['lane_index'], m['style']) for m in main['lane_markings']]}")
    route = sub.route(A, B)
    say(f"[setup] v-sub subscribed to {tiles}; route A->B = {route['cost_m']} m "
        f"over {len(route['edges'])} road(s)")

    # 1. First sighting of a closure -> PROVISIONAL fast-path
    at(0)
    v("v1").observe(FeatureType.ROAD_CLOSURE, *closure, confidence=0.9)
    v("v1").flush(); pipe.pump()
    c = sub.features(FeatureType.ROAD_CLOSURE)
    say(f"[t+0m] v1 reports closure -> v-sub sees: {[(f['status'], f['confidence']) for f in c]}")
    route = sub.route(A, B)
    say(f"         v-sub reroutes A->B = {route['cost_m']} m over {len(route['edges'])} roads "
        "(avoids the possibly-closed main road)")
    closure_id = c[0]["feature_id"]

    # 2. Second vehicle; its ack is lost, it retries -> duplicate, then CONFIRMED
    at(0.5)
    jitter = offset(*closure, 3, -2)
    v("v2").observe(FeatureType.ROAD_CLOSURE, *jitter, confidence=0.9)
    v("v2").transport.lose_next_ack = True
    r1 = v("v2").flush()
    r2 = v("v2").flush()
    pipe.pump()
    say(f"[t+0.5m] v2 upload ack lost ({r1}); retry ack -> duplicates={r2.duplicates}")
    say(f"         closure now: {sub.features(FeatureType.ROAD_CLOSURE)[0]['status']}")

    # 3. GPS jump is rejected at ingest
    at(1)
    v("v3").observe(FeatureType.POTHOLE, *pothole, confidence=0.6)        # also noisy
    at(1 + 2 / 60)
    v("v3").observe(FeatureType.POTHOLE, *offset(*pothole, 5000, 0), confidence=0.9)
    ack = v("v3").flush(); pipe.pump()
    say(f"[t+1m] v3: accepted={ack.accepted} rejected={[(r.seq_no, r.reason) for r in ack.rejected]}"
        " (5 km jump in 2 s); single low-confidence pothole stays a candidate")

    # 4. Speed-limit sign: 5 vehicles read 50, one misreads 80
    for i, (vid, val) in enumerate([("v1", "50"), ("v2", "50"), ("v4", "50"),
                                    ("v5", "50"), ("v6", "80"), ("v8", "50")]):
        at(2 + i * 0.5)
        v(vid).observe(FeatureType.SPEED_LIMIT, *offset(*sign, i % 3, 0), confidence=0.9,
                       attributes={"value": val}, heading=90.0)
        v(vid).flush(); pipe.pump()
    sl = pipe.store.features_in_bbox(CENTER[1] - .01, CENTER[0] - .01, CENTER[1] + .01,
                                     CENTER[0] + .01, types=["SPEED_LIMIT"])
    say(f"[t+5m] speed limit (5x'50', 1x'80'): {sl[0]['attributes']} {sl[0]['status']}")
    sign_id = sl[0]["feature_id"]

    # 5. A vehicle goes offline and sees the closure (buffered in its outbox)
    at(5)
    v("v7").online = False
    v("v7").observe(FeatureType.ROAD_CLOSURE, *closure, confidence=0.95)
    v("v7").flush()
    say(f"[t+5m] v7 offline, closure sighting buffered (outbox={len(v('v7').outbox)})")

    # 6. Temporary obstacle seen once -> provisional, then decays away
    at(10)
    v("v5").observe(FeatureType.OBSTACLE, *obstacle, confidence=0.9)
    v("v5").flush(); pipe.pump()
    at(90)
    retired = pipe.tick()
    say(f"[t+10m] obstacle provisional; [t+90m] tick -> "
        f"{[(d.change_type, d.feature['type']) for d in retired]} (not re-observed, decayed)")

    # 7. Closure is cleared: vehicles drive through and report it missing
    for i, vid in enumerate(["v9", "v10", "v11"]):
        at(91 + i)
        v(vid).observe(FeatureType.ROAD_CLOSURE, *closure, confidence=0.9, negative=True,
                       target_feature_id=closure_id)
        v(vid).flush(); pipe.pump()
    say(f"[t+93m] 3 vehicles pass without seeing it -> v-sub closures: "
        f"{sub.features(FeatureType.ROAD_CLOSURE)}; route A->B back to "
        f"{sub.route(A, B)['cost_m']} m")

    # 8. v7 comes back online: its old sighting must not re-close the road
    at(100)
    v("v7").online = True
    ack = v("v7").flush(); pipe.pump()
    say(f"[t+100m] v7 back online, uploads 95-min-old sighting: accepted={ack.accepted}; "
        f"stale_after_retire={pipe.fusion.counters['stale_after_retire']}; "
        f"closures on map: {len(sub.features(FeatureType.ROAD_CLOSURE))}")

    # 9. Next day: the sign was replaced with 30 km/h
    for i, vid in enumerate(["v1", "v2", "v4", "v12"]):
        clock.set(T0 + DAY + i * MIN)
        v(vid).observe(FeatureType.SPEED_LIMIT, *sign, confidence=0.9,
                       attributes={"value": "30"}, heading=90.0)
        v(vid).flush(); pipe.pump()
    say(f"[day+1] 4 vehicles read '30' -> {pipe.store.get_feature(sign_id)['attributes']}")

    # 10. Uncorroborated pothole candidate expires -> INVALID, v3 trust drops
    clock.set(T0 + DAY + 2 * 3600)
    pipe.tick()
    say(f"[day+1] pothole candidate invalidated: {pipe.fusion.counters['candidates_invalidated']}; "
        f"trust v3={pipe.fusion.trust('v3'):.2f} vs v1={pipe.fusion.trust('v1'):.2f}")

    # Audit trail and time travel
    hist = pipe.store.history(closure_id)
    say("[audit] closure history:")
    for h in hist:
        say(f"   v{h['version']} {h['change_type']:<7} {h['status']:<11} "
            f"evidence={len(h['evidence'])} obs  reason='{h['reason']}'")
    then = pipe.store.as_of(*bbox, T0 + 30 * MIN)
    say(f"[as-of t+30m] {sorted((f['type'], f['status']) for f in then)}")
    say(f"[sync] v-sub tile versions={[sub.local_map[t]['version'] for t in tiles]} "
        f"(server {[pipe.store.tile_version(t) for t in tiles]}), gap repairs={sub.gap_repairs}")
    m = pipe.metrics()
    if verbose:
        print("[metrics]", json.dumps({k: m[k] for k in ("counters", "fusion", "lag")}, indent=1))

    return {"pipeline": pipe, "subscriber": sub, "closure_id": closure_id, "tiles": tiles,
            "sign_id": sign_id, "log": out, "tile": tile}


if __name__ == "__main__":
    run()
