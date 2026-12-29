"""Wires the stages together, mirroring the production topology:

  vehicle --upload--> ingest/validate --> [obs.raw log, keyed by tile]
      --> fusion (per partition) --> [map.proposals log, keyed by tile]
      --> map writer (single writer per tile) --> store + tile change log
      --> distribution --> subscribed vehicles

Each arrow between logs is consumed with committed offsets (at-least-once);
idempotency at each consumer makes the end-to-end effect exactly-once.
"""
from __future__ import annotations

import logging
import statistics
import threading
import time
import uuid
from collections import defaultdict
from typing import Any, Callable, Dict, List, Optional, Tuple

from .auth import Principal, TokenAuthority
from .bus import PartitionedLog
from .distribution import SubscriptionHub
from .fusion import FusionEngine
from .geo import tile_id as tile_of
from .models import (ChangeType, Delta, FeatureStatus, Observation, OverrideRequest,
                     Proposal, Reject, UploadAck)
from .policy import FeatureType, Lifecycle
from .store import MapStore
from .validation import ACCEPTED, DUPLICATE, ServiceArea, Validator

log = logging.getLogger("crowdmap.pipeline")


class Pipeline:
    def __init__(self, db_path: str = ":memory:", clock: Callable[[], float] = time.time,
                 secret: bytes = b"dev-secret-change-me", partitions: int = 16,
                 service_area: Optional[ServiceArea] = None, bootstrap: bool = True) -> None:
        self.clock = clock
        self.auth = TokenAuthority(secret)
        self.store = MapStore(db_path)
        self.validator = Validator(clock, service_area)
        self.fusion = FusionEngine()
        self.hub = SubscriptionHub()
        self.obs_log: PartitionedLog[Tuple[str, float, Observation]] = \
            PartitionedLog("obs.raw", partitions)
        self.proposal_log: PartitionedLog[Proposal] = PartitionedLog("map.proposals", partitions)
        self.dlq: List[Dict[str, Any]] = []
        self.counters: Dict[str, int] = defaultdict(int)
        self.latencies: List[float] = []    # capture -> committed (event time -> commit)
        self.lock = threading.RLock()
        if bootstrap:
            self.fusion.bootstrap(self.store.active_features())

    # --------------------------------------------------------------- ingest
    def ingest(self, observations: List[Observation], principal: Principal) -> UploadAck:
        ack = UploadAck()
        with self.lock:
            now = self.clock()
            for obs in observations:
                status, reason = self.validator.check(obs, principal)
                if status == ACCEPTED:
                    if not obs.trace_id:
                        obs = obs.model_copy(update={"trace_id": uuid.uuid4().hex})
                    tile = tile_of(obs.lat, obs.lon)
                    self.obs_log.produce(tile, (tile, now, obs))
                    ack.accepted.append(obs.seq_no)
                    self.counters["ingest_accepted"] += 1
                elif status == DUPLICATE:
                    ack.duplicates.append(obs.seq_no)
                    self.counters["ingest_duplicate"] += 1
                else:
                    ack.rejected.append(Reject(seq_no=obs.seq_no, reason=reason or "invalid"))
                    self.dlq.append({"obs": obs.model_dump(mode="json"), "reason": reason,
                                     "at": now})
                    self.counters[f"rejected_{reason}"] += 1
        return ack

    # ---------------------------------------------------------- processing
    def pump(self) -> List[Delta]:
        """Drain both logs: fusion, then the single-writer commit + push."""
        with self.lock:
            def on_obs(partition: int, key: str, value: Tuple[str, float, Observation]) -> None:
                _, _, obs = value
                for p in self.fusion.process(obs, partition):
                    self.proposal_log.produce(p.tile_id, p)

            self.obs_log.consume("fusion", on_obs)
            return self._drain_writer()

    def tick(self) -> List[Delta]:
        """Time-driven decisions: decay-based retirement, candidate expiry."""
        with self.lock:
            for p in self.fusion.tick(self.clock()):
                self.proposal_log.produce(p.tile_id, p)
            return self._drain_writer()

    def _drain_writer(self) -> List[Delta]:
        deltas: List[Delta] = []

        def on_proposal(partition: int, key: str, p: Proposal) -> None:
            now = self.clock()
            delta = self.store.apply(p, now)
            if delta is None:
                self.counters["writer_replay_skipped"] += 1
                return
            deltas.append(delta)
            self.counters[f"committed_{p.change_type.value.lower()}"] += 1
            if p.change_type in (ChangeType.CREATE, ChangeType.UPDATE):
                self.latencies.append(max(0.0, now - p.event_time))
            self.hub.publish(delta)
            log.info("commit tile=%s v=%d %s %s %s (%s) traces=%s", delta.tile_id,
                     delta.version, p.change_type.value, p.type.value, p.status.value,
                     p.reason, p.trace_ids[-3:])

        self.proposal_log.consume("writer", on_proposal)
        return deltas

    # ------------------------------------------------------------- override
    def override(self, feature_id: str, req: OverrideRequest,
                 principal: Principal) -> Optional[Delta]:
        with self.lock:
            cur = self.store.get_feature(feature_id)
            if cur is None:
                return None
            now = self.clock()
            attrs = dict(cur["attributes"])
            attrs.update(req.attributes or {})
            status = req.status or FeatureStatus(cur["status"])
            p = Proposal(
                proposal_id="ovr-" + uuid.uuid4().hex[:16], tile_id=cur["tile_id"],
                feature_id=feature_id, change_type=ChangeType.OVERRIDE,
                type=FeatureType(cur["type"]), lifecycle=Lifecycle(cur["lifecycle"]),
                status=status, lat=cur["lat"], lon=cur["lon"], attributes=attrs,
                confidence=cur["confidence"], event_time=now,
                first_seen=cur["valid_from"], last_seen=cur["last_observed_at"],
                reason=req.reason, decided_by=f"user:{principal.subject}",
                track_id=cur["track_id"])
            delta = self.store.apply(p, now)
            self.fusion.on_override(feature_id, req.status, req.attributes, now)
            if delta:
                self.counters["committed_override"] += 1
                self.hub.publish(delta)
            return delta

    # -------------------------------------------------------------- metrics
    def metrics(self) -> Dict[str, Any]:
        lat = sorted(self.latencies)
        pct = (lambda q: round(lat[min(len(lat) - 1, int(q * len(lat)))], 3)) if lat else \
            (lambda q: None)
        return {
            "counters": dict(self.counters),
            "fusion": dict(self.fusion.counters),
            "lag": {"fusion": self.obs_log.lag("fusion"),
                    "writer": self.proposal_log.lag("writer")},
            "active_tracks": len(self.fusion.tracks),
            "dlq_size": len(self.dlq),
            "subscribers": len(self.hub.subs),
            "deltas_delivered": self.hub.delivered,
            "capture_to_commit_s": {"p50": pct(0.5), "p95": pct(0.95),
                                    "mean": round(statistics.mean(lat), 3) if lat else None},
            "vehicle_trust": {v: round(self.fusion.trust(v), 3)
                              for v in sorted(self.fusion.trust_ab)},
        }
