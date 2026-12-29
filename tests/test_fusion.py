"""Correlation, confidence, and new / update / invalid decisions."""
from crowdmap.geo import offset
from crowdmap.policy import FeatureType as T

CLOSURE = T.ROAD_CLOSURE


def test_single_sighting_of_closure_is_provisional(h, here):
    _, deltas = h.send(h.obs("v1", CLOSURE, *here))
    assert [d.change_type for d in deltas] == ["CREATE"]
    [f] = h.features(CLOSURE)
    assert f["status"] == "PROVISIONAL"
    assert f["lifecycle"] == "TEMPORARY"


def test_second_independent_vehicle_confirms(h, here):
    h.send(h.obs("v1", CLOSURE, *here))
    h.at(20)
    _, deltas = h.send(h.obs("v2", CLOSURE, *offset(*here, 4, -3)))
    assert [(d.change_type, d.feature["status"]) for d in deltas] == [("UPDATE", "CONFIRMED")]
    assert len(h.features(CLOSURE)) == 1            # correlated, not a second feature


def test_same_vehicle_cannot_confirm_alone(h, here):
    """One vote per vehicle per pass, and a quorum of distinct vehicles is required."""
    for i in range(10):
        h.at(i * 5)
        h.send(h.obs("v1", CLOSURE, *here))
    [f] = h.features(CLOSURE)
    assert f["status"] == "PROVISIONAL"
    assert h.pipe.fusion.counters["redundant_same_pass"] == 9


def test_far_apart_observations_are_separate_features(h, here):
    h.send(h.obs("v1", CLOSURE, *here))
    h.send(h.obs("v2", CLOSURE, *offset(*here, 0, 500)))
    assert len(h.features(CLOSURE)) == 2


def test_signs_facing_opposite_directions_are_not_merged(h, here):
    for i, v in enumerate(["a", "b", "c"]):
        h.at(i * 10)
        h.send(h.obs(v, T.SPEED_LIMIT, *here, heading=90.0, attributes={"value": "50"}),
               )
        h.send(h.obs(v + "x", T.SPEED_LIMIT, *offset(*here, 5, 0), heading=270.0,
                     attributes={"value": "30"}))
    vals = sorted(f["attributes"]["value"] for f in h.features(T.SPEED_LIMIT))
    assert vals == ["30", "50"]


def test_permanent_feature_needs_quorum_and_is_never_provisional(h, here):
    for i, v in enumerate(["a", "b"]):
        h.at(i * 10)
        h.send(h.obs(v, T.SPEED_LIMIT, *here, attributes={"value": "50"}))
    assert h.features(T.SPEED_LIMIT) == []
    h.send(h.obs("c", T.SPEED_LIMIT, *here, attributes={"value": "50"}))
    [f] = h.features(T.SPEED_LIMIT)
    assert f["status"] == "CONFIRMED" and f["lifecycle"] == "PERMANENT"


def test_conflicting_attribute_minority_is_outvoted(h, here):
    for i, (v, val) in enumerate([("a", "50"), ("b", "50"), ("c", "50"), ("d", "80"),
                                  ("e", "50")]):
        h.at(i * 10)
        h.send(h.obs(v, T.SPEED_LIMIT, *here, attributes={"value": val}))
    [f] = h.features(T.SPEED_LIMIT)
    assert f["attributes"] == {"value": "50"}
    assert f["version"] == 1                        # the misread caused no update


def test_real_sign_change_wins_once_enough_vehicles_agree(h, here):
    for i, v in enumerate("abc"):
        h.at(i * 10)
        h.send(h.obs(v, T.SPEED_LIMIT, *here, attributes={"value": "50"}))
    day = 86_400
    h.at(day)
    h.send(h.obs("x", T.SPEED_LIMIT, *here, attributes={"value": "30"}))
    h.at(day + 10)
    h.send(h.obs("y", T.SPEED_LIMIT, *here, attributes={"value": "30"}))
    assert h.features(T.SPEED_LIMIT)[0]["attributes"] == {"value": "50"}   # 2 < quorum
    h.at(day + 20)
    _, deltas = h.send(h.obs("z", T.SPEED_LIMIT, *here, attributes={"value": "30"}))
    assert deltas and deltas[0].change_type == "UPDATE"
    assert h.features(T.SPEED_LIMIT)[0]["attributes"] == {"value": "30"}


def test_negative_evidence_retires_closure(h, here):
    h.send(h.obs("v1", CLOSURE, *here))
    h.send(h.obs("v2", CLOSURE, *here))
    fid = h.features(CLOSURE)[0]["feature_id"]
    retired = []
    for i, v in enumerate(["n1", "n2", "n3", "n4"]):
        h.at(600 + i * 30)
        _, d = h.send(h.obs(v, CLOSURE, *here, negative=True, target_feature_id=fid))
        retired += d
    assert [d.change_type for d in retired] == ["RETIRE"]
    assert h.features(CLOSURE) == []
    assert h.pipe.store.get_feature(fid)["status"] == "RETIRED"


def test_negative_older_than_latest_sighting_is_ignored(h, here):
    h.at(100)
    h.send(h.obs("v1", CLOSURE, *here))
    h.send(h.obs("v2", CLOSURE, *here))
    _, d = h.send(h.obs("n1", CLOSURE, *here, negative=True, event_time=h.clock() - 50))
    assert d == []
    assert h.pipe.fusion.counters["negative_superseded"] == 1


def test_temporary_feature_decays_and_retires_without_new_sightings(h, here):
    h.send(h.obs("v1", T.OBSTACLE, *here))
    assert h.features(T.OBSTACLE)
    h.at(10 * 60)
    assert h.pipe.tick() == []                      # still within half-lives
    h.at(2 * 3600)
    [d] = h.pipe.tick()
    assert d.change_type == "RETIRE"
    assert h.features(T.OBSTACLE) == []


def test_permanent_feature_does_not_decay(h, here):
    for i, v in enumerate("abc"):
        h.send(h.obs(v, T.SPEED_LIMIT, *here, attributes={"value": "50"}))
    h.at(365 * 86_400)
    assert h.pipe.tick() == []
    assert h.features(T.SPEED_LIMIT)


def test_uncorroborated_candidate_is_invalidated_and_costs_trust(h, here):
    h.send(h.obs("noisy", T.POTHOLE, *here, confidence=0.6))
    assert h.features(T.POTHOLE) == []
    before = h.pipe.fusion.trust("noisy")
    h.at(2 * 86_400)
    h.pipe.tick()
    assert h.pipe.fusion.counters["candidates_invalidated"] == 1
    assert h.pipe.fusion.trust("noisy") < before
    assert h.pipe.fusion.invalidated[0]["vehicles"] == ["noisy"]


def test_confirmation_increases_contributor_trust(h, here):
    before = h.pipe.fusion.trust("v1")
    h.send(h.obs("v1", CLOSURE, *here))
    h.send(h.obs("v2", CLOSURE, *here))
    assert h.pipe.fusion.trust("v1") > before


def test_late_sighting_after_reopening_does_not_reclose_road(h, here):
    h.send(h.obs("v1", CLOSURE, *here))
    h.send(h.obs("v2", CLOSURE, *here))
    old_sighting = h.obs("offline", CLOSURE, *here, event_time=h.clock() + 60)
    for i, v in enumerate(["n1", "n2", "n3"]):
        h.at(600 + i * 30)
        h.send(h.obs(v, CLOSURE, *here, negative=True))
    assert h.features(CLOSURE) == []
    h.at(3600)
    ack, d = h.send(old_sighting)                  # uploaded ~1h late
    assert ack.accepted and d == []
    assert h.features(CLOSURE) == []
    assert h.pipe.fusion.counters["stale_after_retire"] == 1


def test_new_closure_after_reopening_creates_new_feature(h, here):
    h.send(h.obs("v1", CLOSURE, *here))
    h.send(h.obs("v2", CLOSURE, *here))
    first = h.features(CLOSURE)[0]["feature_id"]
    for i, v in enumerate(["n1", "n2", "n3"]):
        h.at(600 + i * 30)
        h.send(h.obs(v, CLOSURE, *here, negative=True))
    h.at(7200)
    h.send(h.obs("v9", CLOSURE, *here))
    [f] = h.features(CLOSURE)
    assert f["feature_id"] != first and f["status"] == "PROVISIONAL"


def test_late_data_is_down_weighted(h, here):
    h.at(3 * 3600)
    h.send(h.obs("fresh", T.CONSTRUCTION_ZONE, *here))
    l_fresh = h.pipe.fusion.tracks[next(iter(h.pipe.fusion.tracks))].log_odds
    h.send(h.obs("late", T.CONSTRUCTION_ZONE, *here, event_time=h.clock() - 3 * 3600))
    tr = next(iter(h.pipe.fusion.tracks.values()))
    gain = tr.log_odds - l_fresh
    assert 0 < gain < l_fresh * 0.75                # 3h old with 6h half-life ~ 0.71x
