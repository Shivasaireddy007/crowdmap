"""Ingest validation, deduplication, and replay safety."""
from crowdmap.auth import Principal
from crowdmap.geo import offset
from crowdmap.pipeline import Pipeline
from crowdmap.policy import FeatureType as T
from crowdmap.validation import ServiceArea


def test_duplicate_upload_is_acked_but_not_reprocessed(h, here):
    o = h.obs("v1", T.ROAD_CLOSURE, *here)
    ack1, d1 = h.send(o)
    ack2, d2 = h.send(o)
    assert ack1.accepted == [o.seq_no] and ack2.duplicates == [o.seq_no]
    assert len(d1) == 1 and d2 == []
    assert h.pipe.store.count_versions() == 1


def test_vehicle_cannot_upload_for_another_vehicle(h, here):
    ack = h.pipe.ingest([h.obs("victim", T.ROAD_CLOSURE, *here)], Principal("attacker"))
    assert ack.rejected[0].reason == "unauthorized_vehicle"


def test_future_timestamp_rejected(h, here):
    ack, _ = h.send(h.obs("v1", T.OBSTACLE, *here, event_time=h.clock() + 3600))
    assert ack.rejected[0].reason == "future_timestamp"


def test_too_late_rejected_but_kept_in_dlq(h, here):
    ack, _ = h.send(h.obs("v1", T.OBSTACLE, *here, event_time=h.clock() - 2 * 3600))
    assert ack.rejected[0].reason == "too_late"
    assert h.pipe.dlq[-1]["reason"] == "too_late"


def test_low_confidence_rejected(h, here):
    ack, _ = h.send(h.obs("v1", T.POTHOLE, *here, confidence=0.3))
    assert ack.rejected[0].reason == "low_confidence"


def test_gps_jump_rejected(h, here):
    h.send(h.obs("v1", T.POTHOLE, *here))
    h.at(1)
    ack, _ = h.send(h.obs("v1", T.POTHOLE, *offset(*here, 10_000, 0)))
    assert ack.rejected[0].reason == "implausible_motion"


def test_normal_driving_is_not_flagged(h, here):
    for i in range(5):
        h.at(i * 10)
        ack, _ = h.send(h.obs("v1", T.POTHOLE, *offset(*here, i * 150, 0)))  # 15 m/s
        assert ack.accepted


def test_outside_service_area_rejected(here):
    from tests.conftest import Harness
    h = Harness()
    h.pipe = Pipeline(clock=h.clock, service_area=ServiceArea(0, 0, 1, 1))
    ack, _ = h.send(h.obs("v1", T.POTHOLE, *here))
    assert ack.rejected[0].reason == "out_of_service_area"


def test_replay_of_entire_log_is_idempotent(h, here):
    """Simulates a fusion crash: state lost, log replayed from offset 0.

    Deterministic proposal ids + unique constraint => no double-applied changes."""
    h.send(h.obs("v1", T.ROAD_CLOSURE, *here))
    h.send(h.obs("v2", T.ROAD_CLOSURE, *here))
    for v in "abc":
        h.send(h.obs(v, T.SPEED_LIMIT, *offset(*here, 200, 0), attributes={"value": "50"}))
    versions_before = h.pipe.store.count_versions()
    tile = h.features()[0]["tile_id"]
    tile_v = h.pipe.store.tile_version(tile)

    from crowdmap.fusion import FusionEngine
    h.pipe.fusion = FusionEngine()             # lost in-memory state
    h.pipe.obs_log.rewind("fusion")
    h.pipe.proposal_log.rewind("writer")
    assert h.pipe.pump() == []
    assert h.pipe.store.count_versions() == versions_before
    assert h.pipe.store.tile_version(tile) == tile_v
    assert h.pipe.counters["writer_replay_skipped"] > 0


def test_writer_failure_redelivers_proposal(h, here, monkeypatch):
    calls = {"n": 0}
    real = h.pipe.store.apply

    def flaky(p, now):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("db failover")
        return real(p, now)

    monkeypatch.setattr(h.pipe.store, "apply", flaky)
    h.pipe.ingest([h.obs("v1", T.ROAD_CLOSURE, *here)], Principal("v1"))
    try:
        h.pipe.pump()
    except RuntimeError:
        pass
    assert h.features(T.ROAD_CLOSURE) == []
    assert h.pipe.proposal_log.lag("writer") == 1    # not committed -> will redeliver
    h.pipe.pump()
    assert len(h.features(T.ROAD_CLOSURE)) == 1


def test_restart_recovers_from_store(tmp_path, here):
    from tests.conftest import Harness
    h1 = Harness(tmp_path)
    h1.send(h1.obs("v1", T.ROAD_CLOSURE, *here))
    h1.send(h1.obs("v2", T.ROAD_CLOSURE, *here))
    fid = h1.features(T.ROAD_CLOSURE)[0]["feature_id"]

    h2 = Harness(tmp_path)                     # new process, same database
    h2.send(h2.obs("v3", T.ROAD_CLOSURE, *offset(*here, 2, 2)))
    feats = h2.features(T.ROAD_CLOSURE)
    assert [f["feature_id"] for f in feats] == [fid]   # associated, not duplicated
