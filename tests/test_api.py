"""HTTP + WebSocket API, end to end (vehicle A uploads -> vehicle B is pushed the change)."""
import pytest
from fastapi.testclient import TestClient

from crowdmap.api import create_app
from crowdmap.geo import offset, tile_id
from crowdmap.pipeline import Pipeline
from crowdmap.simulator import CENTER, T0, SimClock

HERE = offset(*CENTER, 0, 100)
BBOX = f"{CENTER[1] - .01},{CENTER[0] - .01},{CENTER[1] + .01},{CENTER[0] + .01}"


@pytest.fixture
def env():
    clock = SimClock(T0)
    pipe = Pipeline(clock=clock)
    client = TestClient(create_app(pipe, background=False))
    auth = lambda who: {"Authorization": f"Bearer {pipe.auth.issue(who)}"}  # noqa: E731
    return client, pipe, auth


def _obs(vehicle, seq, **kw):
    body = {"vehicle_id": vehicle, "seq_no": seq, "event_time": T0, "lat": HERE[0],
            "lon": HERE[1], "type": "ROAD_CLOSURE", "confidence": 0.9}
    body.update(kw)
    return body


def test_auth_required(env):
    client, _, _ = env
    assert client.get(f"/v1/features?bbox={BBOX}").status_code == 401
    r = client.get(f"/v1/features?bbox={BBOX}", headers={"Authorization": "Bearer v1.bad"})
    assert r.status_code == 401


def test_schema_validation(env):
    client, _, auth = env
    r = client.post("/v1/observations:batch", headers=auth("v1"),
                    json={"observations": [_obs("v1", 1, lat=123.0)]})
    assert r.status_code == 422


def test_upload_query_history(env):
    client, pipe, auth = env
    r = client.post("/v1/observations:batch", headers=auth("v1"),
                    json={"observations": [_obs("v1", 1), _obs("v2", 1)]})
    assert r.json() == {"accepted": [1], "duplicates": [],
                        "rejected": [{"seq_no": 1, "reason": "unauthorized_vehicle"}]}
    pipe.pump()
    feats = client.get(f"/v1/features?bbox={BBOX}", headers=auth("v9")).json()
    assert feats["count"] == 1 and feats["features"][0]["status"] == "PROVISIONAL"
    fid = feats["features"][0]["feature_id"]
    hist = client.get(f"/v1/features/{fid}/history", headers=auth("v9")).json()
    assert hist["versions"][0]["evidence"] == ["v1:1"]
    z, x, y = tile_id(*HERE).split("/")
    snap = client.get(f"/v1/tiles/{z}/{x}/{y}", headers=auth("v9")).json()
    assert snap["version"] == 1 and len(snap["features"]) == 1
    ch = client.get(f"/v1/tiles/{z}/{x}/{y}/changes?since=0", headers=auth("v9")).json()
    assert [c["change_type"] for c in ch["changes"]] == ["CREATE"]


def test_bad_bbox(env):
    client, _, auth = env
    assert client.get("/v1/features?bbox=1,2,3", headers=auth("v1")).status_code == 400
    assert client.get("/v1/features?bbox=-10,-10,10,10",
                      headers=auth("v1")).status_code == 400


def test_admin_endpoints_require_admin(env):
    client, pipe, auth = env
    assert client.get("/v1/admin/metrics", headers=auth("v1")).status_code == 403
    admin = {"Authorization": f"Bearer {pipe.auth.issue_admin()}"}
    assert "counters" in client.get("/v1/admin/metrics", headers=admin).json()


def test_admin_override(env):
    client, pipe, auth = env
    client.post("/v1/observations:batch", headers=auth("v1"),
                json={"observations": [_obs("v1", 1)]})
    pipe.pump()
    fid = pipe.store.active_features()[0]["feature_id"]
    admin = {"Authorization": f"Bearer {pipe.auth.issue_admin()}"}
    r = client.post(f"/v1/admin/features/{fid}/override", headers=admin,
                    json={"status": "RETIRED", "reason": "operator verified reopening"})
    assert r.status_code == 200 and r.json()["change_type"] == "OVERRIDE"


def test_websocket_catch_up_and_live_push(env):
    client, pipe, auth = env
    tile = tile_id(*HERE)
    client.post("/v1/observations:batch", headers=auth("v1"),
                json={"observations": [_obs("v1", 1)]})
    pipe.pump()                                         # tile now at version 1

    with client.websocket_connect(f"/v1/subscribe?token={pipe.auth.issue('car')}") as ws:
        ws.send_json({"type": "subscribe", "tiles": {tile: 0}})
        catch_up = ws.receive_json()
        assert catch_up["type"] == "delta" and catch_up["version"] == 1
        assert ws.receive_json() == {"type": "subscribed", "tiles": {tile: 1}}

        client.post("/v1/observations:batch", headers=auth("v2"),
                    json={"observations": [_obs("v2", 1, event_time=T0 + 10)]})
        pipe.pump()
        live = ws.receive_json()
        assert live["version"] == 2 and live["base_version"] == 1
        assert live["feature"]["status"] == "CONFIRMED"


def test_websocket_rejects_bad_token(env):
    client, _, _ = env
    from starlette.websockets import WebSocketDisconnect
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/v1/subscribe?token=nope") as ws:
            ws.receive_json()
