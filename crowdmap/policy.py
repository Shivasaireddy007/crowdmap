"""Per-feature-class fusion policy.

Thresholds are configuration, not code: production would load these from a
versioned config service so that a rule change can be rolled out (and rolled
back) without redeploying the fusion job. ``RULE_VERSION`` is recorded on every
map change for auditability.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Dict, Optional

RULE_VERSION = "fusion-rules-v1"

HOUR = 3600.0
DAY = 24 * HOUR


class FeatureType(str, Enum):
    ROAD_CLOSURE = "ROAD_CLOSURE"
    OBSTACLE = "OBSTACLE"
    CONSTRUCTION_ZONE = "CONSTRUCTION_ZONE"
    POTHOLE = "POTHOLE"
    SPEED_LIMIT = "SPEED_LIMIT"
    TRAFFIC_SIGN = "TRAFFIC_SIGN"
    LANE_MARKING = "LANE_MARKING"
    ROAD_GEOMETRY = "ROAD_GEOMETRY"


class Lifecycle(str, Enum):
    TEMPORARY = "TEMPORARY"
    PERMANENT = "PERMANENT"


@dataclass(frozen=True)
class Policy:
    lifecycle: Lifecycle
    gate_m: float                      # association radius
    half_life_s: Optional[float]       # evidence decay; None = no decay
    provisional_l: Optional[float]     # None = never publish provisionally
    provisional_min_vehicles: int
    confirm_l: float
    confirm_min_vehicles: int
    retire_l: float                    # hysteresis: well below publish thresholds
    neg_weight: float                  # log-odds removed per negative sighting (x trust)
    candidate_ttl_s: float             # unpublished candidate expires -> INVALID
    max_lateness_s: float              # older observations are archived, not fused
    min_confidence: float = 0.5
    attr_window_s: float = 6 * HOUR    # only recent opinions vote on attributes
    move_update_m: float = 5.0         # centroid drift that triggers a geometry UPDATE
    pass_window_s: float = 60.0        # one vote per vehicle per pass
    tombstone_ttl_s: float = 12 * HOUR


POLICIES: Dict[FeatureType, Policy] = {
    FeatureType.ROAD_CLOSURE: Policy(
        Lifecycle.TEMPORARY, gate_m=40, half_life_s=2 * HOUR,
        provisional_l=1.2, provisional_min_vehicles=1,
        confirm_l=2.5, confirm_min_vehicles=2, retire_l=0.4, neg_weight=1.5,
        candidate_ttl_s=30 * 60, max_lateness_s=6 * HOUR),
    FeatureType.OBSTACLE: Policy(
        Lifecycle.TEMPORARY, gate_m=25, half_life_s=15 * 60,
        provisional_l=1.2, provisional_min_vehicles=1,
        confirm_l=2.5, confirm_min_vehicles=2, retire_l=0.4, neg_weight=1.5,
        candidate_ttl_s=15 * 60, max_lateness_s=1 * HOUR),
    FeatureType.CONSTRUCTION_ZONE: Policy(
        Lifecycle.TEMPORARY, gate_m=60, half_life_s=6 * HOUR,
        provisional_l=1.5, provisional_min_vehicles=1,
        confirm_l=3.0, confirm_min_vehicles=3, retire_l=0.5, neg_weight=1.0,
        candidate_ttl_s=2 * HOUR, max_lateness_s=12 * HOUR),
    FeatureType.POTHOLE: Policy(
        Lifecycle.TEMPORARY, gate_m=8, half_life_s=30 * DAY,
        provisional_l=None, provisional_min_vehicles=0,
        confirm_l=3.0, confirm_min_vehicles=3, retire_l=0.5, neg_weight=1.0,
        candidate_ttl_s=1 * DAY, max_lateness_s=7 * DAY),
    FeatureType.SPEED_LIMIT: Policy(
        Lifecycle.PERMANENT, gate_m=20, half_life_s=None,
        provisional_l=None, provisional_min_vehicles=0,
        confirm_l=3.0, confirm_min_vehicles=3, retire_l=0.5, neg_weight=1.0,
        candidate_ttl_s=3 * DAY, max_lateness_s=30 * DAY),
    FeatureType.TRAFFIC_SIGN: Policy(
        Lifecycle.PERMANENT, gate_m=20, half_life_s=None,
        provisional_l=None, provisional_min_vehicles=0,
        confirm_l=3.0, confirm_min_vehicles=3, retire_l=0.5, neg_weight=1.0,
        candidate_ttl_s=3 * DAY, max_lateness_s=30 * DAY),
    FeatureType.LANE_MARKING: Policy(
        Lifecycle.PERMANENT, gate_m=10, half_life_s=None,
        provisional_l=None, provisional_min_vehicles=0,
        confirm_l=3.0, confirm_min_vehicles=3, retire_l=0.5, neg_weight=1.0,
        candidate_ttl_s=3 * DAY, max_lateness_s=30 * DAY),
    FeatureType.ROAD_GEOMETRY: Policy(
        Lifecycle.PERMANENT, gate_m=15, half_life_s=None,
        provisional_l=None, provisional_min_vehicles=0,
        confirm_l=5.0, confirm_min_vehicles=5, retire_l=0.5, neg_weight=1.0,
        candidate_ttl_s=7 * DAY, max_lateness_s=30 * DAY),
}
