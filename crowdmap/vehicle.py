"""Vehicle-side SDK: durable priority outbox, idempotent uploads, local map cache
with per-tile versions, and gap repair. (Production: SQLite outbox on the vehicle,
gRPC/MQTT transport.)
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Protocol, Tuple

from .auth import Principal
from .models import Observation, UploadAck
from .policy import FeatureType
from .roadgraph import build_graph, nearest_node, shortest_path

SAFETY_TYPES = {FeatureType.ROAD_CLOSURE, FeatureType.OBSTACLE}


class Transport(Protocol):
    def upload(self, batch: List[Observation]) -> UploadAck: ...
    def tile(self, tile_id: str) -> Dict[str, Any]: ...
    def changes_since(self, tile_id: str, since: int) -> List[Dict[str, Any]]: ...


class InProcessTransport:
    """Talks to a Pipeline directly. ``lose_next_ack`` simulates a network failure
    *after* the server stored the batch, which is what forces retries/duplicates."""

    def __init__(self, pipeline, vehicle_id: str) -> None:
        self.pipeline = pipeline
        self.principal = Principal(vehicle_id)
        self.lose_next_ack = False

    def upload(self, batch: List[Observation]) -> UploadAck:
        ack = self.pipeline.ingest(batch, self.principal)
        if self.lose_next_ack:
            self.lose_next_ack = False
            raise ConnectionError("ack lost in transit")
        return ack

    def tile(self, tile_id: str) -> Dict[str, Any]:
        return self.pipeline.store.tile_snapshot(tile_id)

    def changes_since(self, tile_id: str, since: int) -> List[Dict[str, Any]]:
        return self.pipeline.store.changes_since(tile_id, since)


class VehicleAgent:
    def __init__(self, vehicle_id: str, transport: Transport, clock: Callable[[], float],
                 outbox_limit: int = 100_000) -> None:
        self.vehicle_id = vehicle_id
        self.transport = transport
        self.clock = clock
        self.outbox: List[Observation] = []
        self.outbox_limit = outbox_limit
        self.next_seq = 1
        self.online = True
        self.local_map: Dict[str, Dict[str, Any]] = {}   # tile -> {version, features}
        self.gap_repairs = 0
        self.received: List[Dict[str, Any]] = []

    # --------------------------------------------------------------- capture
    def observe(self, type: FeatureType, lat: float, lon: float, confidence: float = 0.9,
                attributes: Optional[Dict[str, str]] = None, negative: bool = False,
                heading: Optional[float] = None, lane_index: Optional[int] = None,
                target_feature_id: Optional[str] = None,
                geometry: Optional[List[Tuple[float, float]]] = None,
                event_time: Optional[float] = None) -> Observation:
        obs = Observation(
            vehicle_id=self.vehicle_id, seq_no=self.next_seq,
            event_time=self.clock() if event_time is None else event_time,
            lat=lat, lon=lon, heading=heading, type=type, attributes=attributes or {},
            confidence=confidence, negative=negative, lane_index=lane_index,
            target_feature_id=target_feature_id, geometry=geometry,
            priority=0 if type in SAFETY_TYPES else 1, sw_version="perception-3.2")
        self.next_seq += 1
        self.outbox.append(obs)
        if len(self.outbox) > self.outbox_limit:      # shed lowest-priority, oldest first
            self.outbox.sort(key=lambda o: (-o.priority, o.event_time))
            self.outbox.pop(0)
        return obs

    # ---------------------------------------------------------------- upload
    def flush(self, max_batch: int = 500) -> Optional[UploadAck]:
        if not self.online or not self.outbox:
            return None
        batch = sorted(self.outbox, key=lambda o: (o.priority, o.seq_no))[:max_batch]
        try:
            ack = self.transport.upload(batch)
        except ConnectionError:
            return None          # keep everything; retry later with the same seq_nos
        done = set(ack.accepted) | set(ack.duplicates) | {r.seq_no for r in ack.rejected}
        self.outbox = [o for o in self.outbox if o.seq_no not in done]
        return ack

    # ------------------------------------------------------------- local map
    def sync_tile(self, tile_id: str) -> None:
        snap = self.transport.tile(tile_id)
        self.local_map[tile_id] = {"version": snap["version"],
                                   "features": {f["feature_id"]: f for f in snap["features"]}}

    def on_delta(self, msg: Dict[str, Any]) -> None:
        """Apply a pushed delta, or repair the gap if we missed some."""
        if msg.get("type", "delta") != "delta":
            return
        self.received.append(msg)
        tile = self.local_map.setdefault(msg["tile_id"], {"version": 0, "features": {}})
        if msg["version"] <= tile["version"]:
            return                                        # duplicate / already applied
        if msg["base_version"] != tile["version"]:
            self.gap_repairs += 1
            for d in self.transport.changes_since(msg["tile_id"], tile["version"]):
                self._apply(tile, d)
            return
        self._apply(tile, msg)

    @staticmethod
    def _apply(tile: Dict[str, Any], d: Dict[str, Any]) -> None:
        if d["version"] <= tile["version"]:
            return
        f = d["feature"]
        if d["change_type"] == "RETIRE" or f["status"] == "RETIRED":
            tile["features"].pop(f["feature_id"], None)
        else:
            tile["features"][f["feature_id"]] = f
        tile["version"] = d["version"]

    def features(self, type: Optional[FeatureType] = None) -> List[Dict[str, Any]]:
        out = [f for t in self.local_map.values() for f in t["features"].values()]
        return [f for f in out if type is None or f["type"] == type.value]

    # ----------------------------------------------------------------- route
    def route(self, start: Tuple[float, float], end: Tuple[float, float]
              ) -> Optional[Dict[str, Any]]:
        """Plan on the *local* map: this is how a vehicle consumes map updates."""
        graph = build_graph(self.features())
        src, dst = nearest_node(graph, *start), nearest_node(graph, *end)
        if src is None or dst is None:
            return None
        return shortest_path(graph, src, dst)
