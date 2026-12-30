"""HTTP + WebSocket API (production: gRPC ingest behind Envoy, REST reads behind a CDN,
MQTT push). Run with:  uvicorn crowdmap.api:create_app --factory
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import uuid
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect

from .auth import Principal
from .geo import tiles_in_bbox
from .models import ObservationBatch, OverrideRequest, UploadAck
from .pipeline import Pipeline
from .roadgraph import build_graph, nearest_node, shortest_path

log = logging.getLogger("crowdmap.api")


def _bbox(bbox: str):
    try:
        min_lon, min_lat, max_lon, max_lat = (float(v) for v in bbox.split(","))
    except ValueError:
        raise HTTPException(400, "bbox must be minLon,minLat,maxLon,maxLat")
    if min_lon > max_lon or min_lat > max_lat:
        raise HTTPException(400, "bbox min must be <= max")
    if (max_lon - min_lon) * (max_lat - min_lat) > 1.0:
        raise HTTPException(400, "bbox too large; page by tiles instead")
    return min_lon, min_lat, max_lon, max_lat


def create_app(pipeline: Optional[Pipeline] = None, background: bool = True,
               tick_interval_s: float = 1.0) -> FastAPI:
    pipe = pipeline or Pipeline(db_path=os.environ.get("CROWDMAP_DB", "crowdmap.db"),
                                secret=os.environ.get("CROWDMAP_SECRET",
                                                      "dev-secret-change-me").encode())

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI):
        task = None
        if background:
            async def loop() -> None:
                since_tick = 0.0
                while True:
                    try:
                        pipe.pump()
                        since_tick += 0.05
                        if since_tick >= tick_interval_s:
                            pipe.tick()
                            since_tick = 0.0
                    except Exception:     # keep the loop alive; record is redelivered
                        log.exception("pipeline loop error")
                    await asyncio.sleep(0.05)
            task = asyncio.create_task(loop())
        yield
        if task:
            task.cancel()

    app = FastAPI(title="CrowdMap", version="0.1.0", lifespan=lifespan)
    app.state.pipeline = pipe

    def principal(authorization: Optional[str] = Header(None)) -> Principal:
        token = authorization[7:] if authorization and authorization.startswith("Bearer ") \
            else None
        p = pipe.auth.verify(token)
        if p is None:
            raise HTTPException(401, "invalid or missing bearer token")
        return p

    def admin(p: Principal = Depends(principal)) -> Principal:
        if not p.is_admin:
            raise HTTPException(403, "admin role required")
        return p

    # ------------------------------------------------------------ ingest
    @app.post("/v1/observations:batch", response_model=UploadAck)
    async def upload(batch: ObservationBatch, p: Principal = Depends(principal)) -> UploadAck:
        return pipe.ingest(batch.observations, p)

    # ------------------------------------------------------------- reads
    @app.get("/v1/features")
    async def features(bbox: str, types: Optional[str] = None,
                       min_confidence: float = Query(0.0, ge=0, le=1),
                       include_provisional: bool = True,
                       _: Principal = Depends(principal)) -> Dict[str, Any]:
        b = _bbox(bbox)
        feats = pipe.store.features_in_bbox(
            *b, types=types.split(",") if types else None, min_confidence=min_confidence,
            include_provisional=include_provisional)
        return {"bbox": b, "count": len(feats), "features": feats}

    @app.get("/v1/features/{feature_id}")
    async def feature(feature_id: str, _: Principal = Depends(principal)) -> Dict[str, Any]:
        f = pipe.store.get_feature(feature_id)
        if f is None:
            raise HTTPException(404, "feature not found")
        return f

    @app.get("/v1/features/{feature_id}/history")
    async def history(feature_id: str, _: Principal = Depends(principal)) -> Dict[str, Any]:
        h = pipe.store.history(feature_id)
        if not h:
            raise HTTPException(404, "feature not found")
        return {"feature_id": feature_id, "versions": h}

    @app.get("/v1/map/as-of")
    async def as_of(bbox: str, ts: float, _: Principal = Depends(principal)) -> Dict[str, Any]:
        feats = pipe.store.as_of(*_bbox(bbox), ts)
        return {"ts": ts, "count": len(feats), "features": feats}

    @app.get("/v1/tiles/{z}/{x}/{y}")
    async def tile(z: int, x: int, y: int, _: Principal = Depends(principal)) -> Dict[str, Any]:
        return pipe.store.tile_snapshot(f"{z}/{x}/{y}")

    @app.get("/v1/tiles/{z}/{x}/{y}/changes")
    async def changes(z: int, x: int, y: int, since: int = Query(0, ge=0),
                      _: Principal = Depends(principal)) -> Dict[str, Any]:
        tid = f"{z}/{x}/{y}"
        return {"tile_id": tid, "since": since, "version": pipe.store.tile_version(tid),
                "changes": pipe.store.changes_since(tid, since)}

    @app.get("/v1/tiles")
    async def tiles_for_bbox(bbox: str, _: Principal = Depends(principal)) -> Dict[str, Any]:
        ids = list(tiles_in_bbox(*_bbox(bbox)))
        return {"tiles": {t: pipe.store.tile_version(t) for t in ids}}

    @app.get("/v1/graph")
    async def graph(bbox: str, _: Principal = Depends(principal)) -> Dict[str, Any]:
        """Road connectivity for a region: nodes, edges (with closures, hazards,
        speed limit, lane info) and adjacency over passable edges."""
        return build_graph(pipe.store.features_in_bbox(*_bbox(bbox)))

    @app.get("/v1/route")
    async def route(bbox: str, start: str = Query(..., alias="from"),
                    end: str = Query(..., alias="to"),
                    _: Principal = Depends(principal)) -> Dict[str, Any]:
        try:
            a = tuple(float(v) for v in start.split(","))
            b = tuple(float(v) for v in end.split(","))
        except ValueError:
            raise HTTPException(400, "from/to must be lat,lon")
        g = build_graph(pipe.store.features_in_bbox(*_bbox(bbox)))
        src, dst = nearest_node(g, *a), nearest_node(g, *b)
        path = shortest_path(g, src, dst) if src and dst else None
        if path is None:
            raise HTTPException(404, "no passable route")
        return path

    # ----------------------------------------------------------- ops/admin
    @app.post("/v1/admin/features/{feature_id}/override")
    async def override(feature_id: str, req: OverrideRequest,
                       p: Principal = Depends(admin)) -> Dict[str, Any]:
        delta = pipe.override(feature_id, req, p)
        if delta is None:
            raise HTTPException(404, "feature not found")
        return delta.to_dict()

    @app.get("/v1/admin/metrics")
    async def metrics(_: Principal = Depends(admin)) -> Dict[str, Any]:
        return pipe.metrics()

    @app.get("/v1/admin/dlq")
    async def dlq(limit: int = 100, _: Principal = Depends(admin)) -> List[Dict[str, Any]]:
        return pipe.dlq[-limit:]

    @app.get("/healthz")
    async def healthz() -> Dict[str, str]:
        return {"status": "ok"}

    # -------------------------------------------------------- push (WS)
    @app.websocket("/v1/subscribe")
    async def subscribe(ws: WebSocket, token: str = Query(...)) -> None:
        """Client -> {"type":"subscribe","tiles":{"15/x/y": local_version, ...}}
                     {"type":"unsubscribe","tiles":["15/x/y"]}
           Server -> catch-up deltas, {"type":"subscribed",...}, then live deltas."""
        p = pipe.auth.verify(token)
        if p is None:
            await ws.close(code=4401)
            return
        await ws.accept()
        sub_id = f"{p.subject}:{uuid.uuid4().hex[:8]}"
        queue: "asyncio.Queue[Dict[str, Any]]" = asyncio.Queue(maxsize=10_000)

        def deliver(msg: Dict[str, Any]) -> None:
            queue.put_nowait(msg)   # QueueFull -> hub drops us; client resyncs

        async def sender() -> None:
            while True:
                await ws.send_json(await queue.get())

        send_task = asyncio.create_task(sender())
        try:
            while True:
                msg = await ws.receive_json()
                if msg.get("type") == "subscribe":
                    tiles: Dict[str, int] = msg.get("tiles", {})
                    # Register + read catch-up with no await in between, so no
                    # commit can slip through the gap (single event loop).
                    pipe.hub.subscribe(sub_id, deliver, tiles.keys())
                    for t, v in tiles.items():
                        for d in pipe.store.changes_since(t, int(v)):
                            deliver({"type": "delta", **d})
                    deliver({"type": "subscribed",
                             "tiles": {t: pipe.store.tile_version(t) for t in tiles}})
                elif msg.get("type") == "unsubscribe":
                    pipe.hub.unsubscribe(sub_id, msg.get("tiles", []))
        except WebSocketDisconnect:
            pass
        finally:
            pipe.hub.unsubscribe(sub_id)
            send_task.cancel()

    return app

