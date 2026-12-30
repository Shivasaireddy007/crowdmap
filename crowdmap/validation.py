"""Ingest-time validation and deduplication (stateless + per-vehicle state).

Rejections carry a reason code and go to the dead-letter log, so noisy or
malicious sources can be analysed without blocking the pipeline.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable, Dict, Optional, Tuple

from .auth import Principal
from .geo import haversine_m
from .models import Observation
from .policy import POLICIES, FeatureType

ACCEPTED = "accepted"
DUPLICATE = "duplicate"
REJECTED = "rejected"


@dataclass(frozen=True)
class ServiceArea:
    min_lat: float
    min_lon: float
    max_lat: float
    max_lon: float

    def contains(self, lat: float, lon: float) -> bool:
        return self.min_lat <= lat <= self.max_lat and self.min_lon <= lon <= self.max_lon


class LRUSet:
    """Bounded set for idempotency keys (production: Redis SET with TTL)."""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._d: "OrderedDict[str, None]" = OrderedDict()

    def __contains__(self, key: str) -> bool:
        return key in self._d

    def add(self, key: str) -> None:
        self._d[key] = None
        self._d.move_to_end(key)
        if len(self._d) > self.capacity:
            self._d.popitem(last=False)


class Validator:
    def __init__(self, clock: Callable[[], float], service_area: Optional[ServiceArea] = None,
                 max_future_skew_s: float = 30.0, max_speed_mps: float = 70.0,
                 dedup_capacity: int = 1_000_000) -> None:
        self.clock = clock
        self.service_area = service_area
        self.max_future_skew_s = max_future_skew_s
        self.max_speed_mps = max_speed_mps
        self.seen = LRUSet(dedup_capacity)
        # vehicle_id -> (event_time, lat, lon, accuracy) of last accepted fix
        self.last_fix: Dict[str, Tuple[float, float, float, float]] = {}

    def check(self, obs: Observation, principal: Principal) -> Tuple[str, Optional[str]]:
        if principal.subject != obs.vehicle_id:
            return REJECTED, "unauthorized_vehicle"
        if obs.obs_id in self.seen:
            return DUPLICATE, None

        now = self.clock()
        policy = POLICIES[obs.type]
        if obs.event_time > now + self.max_future_skew_s:
            return REJECTED, "future_timestamp"
        if now - obs.event_time > policy.max_lateness_s:
            return REJECTED, "too_late"
        if self.service_area and not self.service_area.contains(obs.lat, obs.lon):
            return REJECTED, "out_of_service_area"
        if obs.confidence < policy.min_confidence:
            return REJECTED, "low_confidence"
        if obs.type == FeatureType.ROAD_GEOMETRY and not obs.negative and not obs.geometry:
            return REJECTED, "geometry_required"
        if not self._plausible_motion(obs):
            return REJECTED, "implausible_motion"

        self.seen.add(obs.obs_id)
        return ACCEPTED, None

    def _plausible_motion(self, obs: Observation) -> bool:
        """Reject GPS jumps / spoofing: implied speed from the previous fix.

        Only checked for in-order fixes; backlog uploaded out of order after an
        outage is not penalised (production: per-vehicle trajectory buffer).
        """
        prev = self.last_fix.get(obs.vehicle_id)
        if prev is not None and obs.event_time > prev[0]:
            dt = max(obs.event_time - prev[0], 0.5)
            dist = haversine_m(prev[1], prev[2], obs.lat, obs.lon)
            slack = 2 * (prev[3] + obs.accuracy_m)   # allow for positioning error
            if max(0.0, dist - slack) / dt > self.max_speed_mps:
                return False
        if prev is None or obs.event_time > prev[0]:
            self.last_fix[obs.vehicle_id] = (obs.event_time, obs.lat, obs.lon, obs.accuracy_m)
        return True
