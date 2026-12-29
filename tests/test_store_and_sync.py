"""Versioning, audit history, time travel, and propagation to vehicles."""
from crowdmap.geo import offset
from crowdmap.models import FeatureStatus, OverrideRequest
from crowdmap.auth import Principal
from crowdmap.policy import FeatureType as T
from crowdmap.simulator import CENTER, run
from crowdmap.vehicle import InProcessTransport, VehicleAgent

BBOX = (CENTER[1] - .05, CENTER[0] - .05, CENTER[1] + .05, CENTER[0] + .05)


def _closure_lifecycle(h, here):
    h.send(h.obs("v1", T.ROAD_CLOSURE, *here))
    h.at(30)
    h.send(h.obs("v2", T.ROAD_CLOSURE, *here))
    for i, v in enumerate(["n1", "n2", "n3"]):
        h.at(1800 + i * 30)
        h.send(h.obs(v, T.ROAD_CLOSURE, *here, negative=True))


def test_tile_versions_are_monotonic_and_deltas_chain(h, here):
    _closure_lifecycle(h, here)
    tile = h.pipe.store.features_in_bbox(*BBOX, include_retired=True)[0]["tile_id"]
    changes = h.pipe.store.changes_since(tile, 0)
    assert [c["version"] for c in changes] == [1, 2, 3]
    assert all(c["base_version"] == c["version"] - 1 for c in changes)
    assert [c["change_type"] for c in changes] == ["CREATE", "UPDATE", "RETIRE"]
    assert h.pipe.store.changes_since(tile, 2)[0]["version"] == 3


def test_history_records_evidence_rule_and_reason(h, here):
    _closure_lifecycle(h, here)
    fid = h.pipe.store.features_in_bbox(*BBOX, include_retired=True)[0]["feature_id"]
    hist = h.pipe.store.history(fid)
    assert [x["status"] for x in hist] == ["PROVISIONAL", "CONFIRMED", "RETIRED"]
    assert hist[0]["evidence"] == ["v1:1"]
    assert set(hist[1]["evidence"]) == {"v1:1", "v2:1"}
    assert all(x["decided_by"].startswith("fusion-rules-") for x in hist)
    assert all(x["trace_ids"] for x in hist)            # end-to-end traceability


def test_as_of_time_travel(h, here):
    _closure_lifecycle(h, here)
    t0 = h.pipe.store.history(
        h.pipe.store.features_in_bbox(*BBOX, include_retired=True)[0]["feature_id"]
    )[0]["committed_at"]
    assert [f["status"] for f in h.pipe.store.as_of(*BBOX, t0 + 60)] == ["CONFIRMED"]
    assert h.pipe.store.as_of(*BBOX, t0 + 7200) == []
    assert h.pipe.store.as_of(*BBOX, t0 - 1) == []


def test_bbox_query_filters(h, here):
    h.send(h.obs("v1", T.ROAD_CLOSURE, *here))                     # provisional
    for v in "abc":
        h.send(h.obs(v, T.POTHOLE, *offset(*here, 100, 0)))       # confirmed
    st = h.pipe.store
    assert len(st.features_in_bbox(*BBOX)) == 2
    assert len(st.features_in_bbox(*BBOX, include_provisional=False)) == 1
    assert len(st.features_in_bbox(*BBOX, types=["POTHOLE"])) == 1
    assert st.features_in_bbox(0, 0, 1, 1) == []


def test_subscriber_receives_updates_and_repairs_gaps(h, here):
    from crowdmap.geo import tile_id
    tile = tile_id(*here)
    car = VehicleAgent("car", InProcessTransport(h.pipe, "car"), h.clock)
    car.sync_tile(tile)
    h.pipe.hub.subscribe("car", car.on_delta, [tile])
    h.send(h.obs("v1", T.ROAD_CLOSURE, *here))
    assert car.features(T.ROAD_CLOSURE)[0]["status"] == "PROVISIONAL"

    h.pipe.hub.unsubscribe("car")                       # connection drops...
    h.send(h.obs("v2", T.ROAD_CLOSURE, *here))          # ...misses v2 (CONFIRMED)
    h.pipe.hub.subscribe("car", car.on_delta, [tile])   # reconnects
    for i, v in enumerate(["n1", "n2", "n3"]):
        h.at(1800 + i * 30)
        h.send(h.obs(v, T.ROAD_CLOSURE, *here, negative=True))
    assert car.gap_repairs == 1
    assert car.local_map[tile]["version"] == h.pipe.store.tile_version(tile)
    assert car.features(T.ROAD_CLOSURE) == []


def test_vehicle_outbox_survives_outage_and_lost_ack(h, here):
    car = VehicleAgent("car", InProcessTransport(h.pipe, "car"), h.clock)
    car.online = False
    car.observe(T.POTHOLE, *here)
    car.observe(T.ROAD_CLOSURE, *offset(*here, 50, 0))
    assert car.flush() is None and len(car.outbox) == 2
    car.online = True
    car.transport.lose_next_ack = True
    assert car.flush() is None and len(car.outbox) == 2   # stored server-side, ack lost
    ack = car.flush()
    assert sorted(ack.duplicates) == [1, 2] and car.outbox == []
    assert h.pipe.counters["ingest_accepted"] == 2


def test_safety_observations_upload_first(h, here):
    car = VehicleAgent("car", InProcessTransport(h.pipe, "car"), h.clock)
    car.observe(T.POTHOLE, *here)
    car.observe(T.LANE_MARKING, *here)
    car.observe(T.ROAD_CLOSURE, *here)
    ack = car.flush(max_batch=1)
    assert ack.accepted == [3]


def test_admin_override_is_audited_and_sticks(h, here):
    h.send(h.obs("v1", T.ROAD_CLOSURE, *here))
    fid = h.features(T.ROAD_CLOSURE)[0]["feature_id"]
    d = h.pipe.override(fid, OverrideRequest(status=FeatureStatus.RETIRED,
                                             reason="city confirmed reopening"),
                        Principal("admin", is_admin=True))
    assert d.change_type == "OVERRIDE"
    last = h.pipe.store.history(fid)[-1]
    assert last["decided_by"] == "user:admin" and last["reason"] == "city confirmed reopening"
    assert h.features(T.ROAD_CLOSURE) == []


def test_simulator_scenario_end_to_end():
    r = run(verbose=False)
    pipe, sub = r["pipeline"], r["subscriber"]
    assert [x["status"] for x in pipe.store.history(r["closure_id"])] == \
        ["PROVISIONAL", "CONFIRMED", "RETIRED"]
    assert pipe.store.get_feature(r["sign_id"])["attributes"] == {"value": "30"}
    assert sub.local_map[r["tile"]]["version"] == pipe.store.tile_version(r["tile"])
    assert pipe.fusion.counters["stale_after_retire"] == 1
