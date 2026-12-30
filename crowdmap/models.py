"""Wire models (API contract) and internal pipeline messages."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from pydantic import BaseModel, Field, field_validator

from .geo import midpoint
from .policy import FeatureType, Lifecycle


# --------------------------------------------------------------------------- #
# Wire models (vehicle -> cloud). Production would use protobuf over gRPC;   #
# the fields are identical.                                                   #
# --------------------------------------------------------------------------- #
class Observation(BaseModel):
    vehicle_id: str = Field(..., min_length=1, max_length=64)
    seq_no: int = Field(..., ge=0, description="Monotonic per vehicle; idempotency key")
    event_time: float = Field(..., description="Capture time, epoch seconds (event time)")
    lat: float = Field(..., ge=-90, le=90)
    lon: float = Field(..., ge=-180, le=180)
    heading: Optional[float] = Field(None, ge=0, lt=360)
    accuracy_m: float = Field(3.0, gt=0, le=100)
    type: FeatureType
    attributes: Dict[str, str] = Field(default_factory=dict)
    confidence: float = Field(..., ge=0, le=1)
    negative: bool = Field(False, description="Passed here and did NOT see this feature type")
    target_feature_id: Optional[str] = None
    lane_index: Optional[int] = Field(None, ge=0, le=16)
    geometry: Optional[List[Tuple[float, float]]] = Field(
        None, min_length=2, max_length=500,
        description="Polyline [[lat, lon], ...] for ROAD_GEOMETRY / LANE_MARKING")
    priority: int = Field(1, ge=0, le=2, description="0 = safety-critical, 2 = bulk")
    trace_id: Optional[str] = None
    sw_version: Optional[str] = None

    @field_validator("geometry")
    @classmethod
    def _valid_polyline(cls, v):
        if v is not None:
            for lat, lon in v:
                if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                    raise ValueError("polyline coordinate out of range")
        return v

    @property
    def obs_id(self) -> str:
        return f"{self.vehicle_id}:{self.seq_no}"

    @property
    def anchor(self) -> Tuple[float, float]:
        """Where the observed feature is: polyline midpoint, else the reported point."""
        return midpoint(self.geometry) if self.geometry else (self.lat, self.lon)


class ObservationBatch(BaseModel):
    observations: List[Observation] = Field(..., min_length=1, max_length=1000)


class Reject(BaseModel):
    seq_no: int
    reason: str


class UploadAck(BaseModel):
    accepted: List[int] = Field(default_factory=list)
    duplicates: List[int] = Field(default_factory=list)
    rejected: List[Reject] = Field(default_factory=list)


class FeatureStatus(str, Enum):
    PROVISIONAL = "PROVISIONAL"
    CONFIRMED = "CONFIRMED"
    RETIRED = "RETIRED"


class ChangeType(str, Enum):
    CREATE = "CREATE"
    UPDATE = "UPDATE"
    RETIRE = "RETIRE"
    OVERRIDE = "OVERRIDE"


class OverrideRequest(BaseModel):
    status: Optional[FeatureStatus] = None
    attributes: Optional[Dict[str, str]] = None
    reason: str = Field(..., min_length=3)


# --------------------------------------------------------------------------- #
# Internal messages                                                           #
# --------------------------------------------------------------------------- #
@dataclass
class Proposal:
    """Output of fusion; input of the single-writer map store (topic map.proposals)."""
    proposal_id: str           # deterministic -> replay-safe
    tile_id: str
    feature_id: str
    change_type: ChangeType
    type: FeatureType
    lifecycle: Lifecycle
    status: FeatureStatus
    lat: float
    lon: float
    attributes: Dict[str, str]
    confidence: float
    event_time: float          # event time of the observation / tick that caused it
    first_seen: float
    last_seen: float
    evidence: List[str] = field(default_factory=list)   # contributing obs_ids
    trace_ids: List[str] = field(default_factory=list)
    reason: str = ""
    decided_by: str = ""
    track_id: str = ""
    geometry: Optional[List[Tuple[float, float]]] = None


@dataclass
class Delta:
    """A committed map change, as pushed to vehicles (topic map.changes)."""
    tile_id: str
    version: int
    base_version: int
    change_type: str
    feature: Dict[str, Any]
    committed_at: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tile_id": self.tile_id, "version": self.version,
            "base_version": self.base_version, "change_type": self.change_type,
            "feature": self.feature, "committed_at": self.committed_at,
        }
