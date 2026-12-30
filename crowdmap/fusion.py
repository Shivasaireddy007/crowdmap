"""Correlation and fusion engine (production: a Flink job keyed by tile).

For every validated observation:
  1. associate it with an existing track (same type, within gate, compatible
     heading / lane) or open a new candidate track;
  2. update the track's evidence (log-odds, weighted by vehicle trust, decayed in
     *event time* for temporary features);
  3. update per-vehicle attribute opinions (conflict resolution by weighted vote);
  4. decide: CREATE (provisional / confirmed), UPDATE, RETIRE, or keep waiting.

``tick(now)`` handles decay-driven retirement and expiry of uncorroborated
candidates (INVALID) when no new observations arrive.

Determinism: decisions made while processing are evaluated at the partition
*watermark* (max event time seen), never at wall-clock time, and proposal ids are
derived from (track_id, sequence). Replaying the log therefore yields identical
proposals, which the store de-duplicates -> effectively exactly-once.
"""
from __future__ import annotations

import hashlib
import math
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .geo import (Polyline, haversine_m, heading_diff_deg, midpoint, point_to_polyline_m,
                  polyline_distance_m, resample, tile_id as tile_of)
from .models import ChangeType, FeatureStatus, Observation, Proposal
from .policy import POLICIES, RULE_VERSION, FeatureType, Policy
from .validation import LRUSet

MAX_EVIDENCE = 50
HEADING_TOLERANCE_DEG = 45.0
ATTR_CHANGE_MARGIN = 1.5


def _logit(p: float) -> float:
    p = min(max(p, 0.5), 0.99)
    return math.log(p / (1 - p))


def _sigmoid(x: float) -> float:
    return 1.0 / (1.0 + math.exp(-x))


def _h(*parts: str) -> str:
    return hashlib.sha1(":".join(parts).encode()).hexdigest()[:16]


def _poly(g) -> Optional[Polyline]:
    return [tuple(p) for p in g] if g else None


def _neighbour_tiles(tile: str) -> List[str]:
    z, x, y = (int(v) for v in tile.split("/"))
    return [f"{z}/{x + dx}/{y + dy}" for dx in (-1, 0, 1) for dy in (-1, 0, 1)]


@dataclass
class Track:
    track_id: str
    type: FeatureType
    tile_id: str                      # anchor tile = owner partition
    lat: float
    lon: float
    heading: Optional[float]
    lane_index: Optional[int]
    first_seen: float
    last_seen: float                  # latest positive sighting (event time)
    log_odds: float = 0.0
    t_ref: float = 0.0                # event time at which log_odds is expressed
    pos_weight: float = 0.0
    vehicles: Dict[str, float] = field(default_factory=dict)       # positive votes
    neg_vehicles: Dict[str, float] = field(default_factory=dict)   # negative votes
    # attr -> vehicle -> (value, weight, event_time): each vehicle's latest opinion
    opinions: Dict[str, Dict[str, Tuple[str, float, float]]] = field(
        default_factory=lambda: defaultdict(dict))
    evidence: List[str] = field(default_factory=list)
    trace_ids: List[str] = field(default_factory=list)
    status: Optional[FeatureStatus] = None      # None = unpublished candidate
    feature_id: Optional[str] = None
    published_attrs: Dict[str, str] = field(default_factory=dict)
    pinned_attrs: Dict[str, str] = field(default_factory=dict)     # operator overrides
    published_lat: float = 0.0
    published_lon: float = 0.0
    geometry: Optional[Polyline] = None          # fused polyline (resampled)
    published_geometry: Optional[Polyline] = None
    seq: int = 0
    retired_at: Optional[float] = None

    @property
    def policy(self) -> Policy:
        return POLICIES[self.type]

    def l_at(self, t: float) -> float:
        hl = self.policy.half_life_s
        if hl is None or t <= self.t_ref:
            return self.log_odds
        return self.log_odds * 0.5 ** ((t - self.t_ref) / hl)

    def add_evidence(self, delta: float, t: float) -> None:
        hl = self.policy.half_life_s
        if t >= self.t_ref:
            self.log_odds = self.l_at(t) + delta
            self.t_ref = t
        else:
            # Late observation: its contribution is decayed by how stale it is
            # relative to the track's current reference time.
            if hl is not None:
                delta *= 0.5 ** ((self.t_ref - t) / hl)
            self.log_odds += delta

    def remember(self, obs: Observation) -> None:
        self.evidence.append(obs.obs_id)
        if obs.trace_id:
            self.trace_ids.append(obs.trace_id)
        del self.evidence[:-MAX_EVIDENCE]
        del self.trace_ids[:-MAX_EVIDENCE]


class FusionEngine:
    def __init__(self, processed_capacity: int = 1_000_000) -> None:
        self.tracks: Dict[str, Track] = {}
        self.by_tile: Dict[str, set] = defaultdict(set)
        self.by_feature: Dict[str, str] = {}
        self.tombstones: Dict[str, List[Track]] = defaultdict(list)
        self.watermarks: Dict[int, float] = defaultdict(float)
        self.processed = LRUSet(processed_capacity)
        self.trust_ab: Dict[str, List[float]] = {}
        self.counters: Dict[str, int] = defaultdict(int)
        self.invalidated: List[Dict] = []    # audit trail of INVALID candidates

    # ------------------------------------------------------------------ trust
    def trust(self, vehicle_id: str) -> float:
        a, b = self.trust_ab.get(vehicle_id, (2.0, 1.0))
        return min(max(a / (a + b), 0.1), 1.0)

    def _reward(self, track: Track) -> None:
        for v in track.vehicles:
            self.trust_ab.setdefault(v, [2.0, 1.0])[0] += 1.0

    def _penalise(self, track: Track) -> None:
        for v in track.vehicles:
            self.trust_ab.setdefault(v, [2.0, 1.0])[1] += 1.0

    # ------------------------------------------------------------- recovery
    def bootstrap(self, features: List[Dict]) -> None:
        """Cold-start from the trusted map (production restores a Flink checkpoint)."""
        for f in features:
            ft = FeatureType(f["type"])
            pol = POLICIES[ft]
            tr = Track(track_id=f["track_id"], type=ft, tile_id=f["tile_id"],
                       lat=f["lat"], lon=f["lon"], heading=None, lane_index=None,
                       first_seen=f["valid_from"], last_seen=f["last_observed_at"],
                       log_odds=max(_logit(f["confidence"]), pol.confirm_l
                                    if f["status"] == "CONFIRMED" else 0.0),
                       t_ref=f["last_observed_at"], pos_weight=1.0,
                       status=FeatureStatus(f["status"]), feature_id=f["feature_id"],
                       published_attrs=dict(f["attributes"]),
                       published_lat=f["lat"], published_lon=f["lon"], seq=f["version"],
                       geometry=_poly(f.get("geometry")),
                       published_geometry=_poly(f.get("geometry")))
            self._index(tr)

    # ------------------------------------------------------------ indexing
    def _index(self, tr: Track) -> None:
        self.tracks[tr.track_id] = tr
        self.by_tile[tr.tile_id].add(tr.track_id)
        if tr.feature_id:
            self.by_feature[tr.feature_id] = tr.track_id

    def _drop(self, tr: Track, tombstone_at: Optional[float]) -> None:
        self.tracks.pop(tr.track_id, None)
        self.by_tile[tr.tile_id].discard(tr.track_id)
        if tr.feature_id:
            self.by_feature.pop(tr.feature_id, None)
        if tombstone_at is not None:
            tr.retired_at = tombstone_at
            self.tombstones[tr.tile_id].append(tr)

    def _matches(self, tr: Track, obs: Observation, use_heading: bool) -> Optional[float]:
        if tr.type != obs.type:
            return None
        if tr.geometry and obs.geometry:
            d = polyline_distance_m(tr.geometry, obs.geometry)[0]
        elif tr.geometry:
            d = point_to_polyline_m(obs.lat, obs.lon, tr.geometry)
        else:
            d = haversine_m(tr.lat, tr.lon, *obs.anchor)
        if d > tr.policy.gate_m:
            return None
        if use_heading and tr.heading is not None and obs.heading is not None \
                and heading_diff_deg(tr.heading, obs.heading) > HEADING_TOLERANCE_DEG:
            return None
        if tr.lane_index is not None and obs.lane_index is not None \
                and tr.lane_index != obs.lane_index:
            return None
        return d

    def _associate(self, obs: Observation, tile: str, use_heading: bool = True,
                   pool: Optional[List[Track]] = None) -> Optional[Track]:
        if pool is None:
            pool = [self.tracks[t] for nt in _neighbour_tiles(tile)
                    for t in self.by_tile.get(nt, ())]
        best, best_d = None, float("inf")
        for tr in pool:
            d = self._matches(tr, obs, use_heading)
            if d is not None and d < best_d:
                best, best_d = tr, d
        return best

    # ------------------------------------------------------------ processing
    def process(self, obs: Observation, partition: int = 0) -> List[Proposal]:
        if obs.obs_id in self.processed:
            self.counters["dup_in_processor"] += 1
            return []
        self.processed.add(obs.obs_id)
        wm = self.watermarks[partition] = max(self.watermarks[partition], obs.event_time)
        tile = tile_of(*obs.anchor)
        if obs.negative:
            return self._negative(obs, tile, wm)
        return self._positive(obs, tile, wm)

    def _positive(self, obs: Observation, tile: str, now: float) -> List[Proposal]:
        tr = self._associate(obs, tile)
        if tr is None:
            tomb_pool = [t for nt in _neighbour_tiles(tile) for t in self.tombstones.get(nt, ())]
            tomb = self._associate(obs, tile, pool=tomb_pool)
            if tomb is not None and obs.event_time <= (tomb.retired_at or 0):
                # Captured before the feature was retired: stale (e.g. an offline
                # vehicle uploading a sighting of a closure that has since reopened).
                self.counters["stale_after_retire"] += 1
                return []
            tr = Track(track_id="trk-" + _h(obs.obs_id), type=obs.type, tile_id=tile,
                       lat=obs.anchor[0], lon=obs.anchor[1], heading=obs.heading,
                       lane_index=obs.lane_index, first_seen=obs.event_time,
                       last_seen=obs.event_time, t_ref=obs.event_time)
            self._index(tr)
            self.counters["candidates_opened"] += 1

        pol = tr.policy
        last = tr.vehicles.get(obs.vehicle_id)
        if last is not None and abs(obs.event_time - last) < pol.pass_window_s:
            self.counters["redundant_same_pass"] += 1
            return []

        w = self.trust(obs.vehicle_id)
        tr.add_evidence(w * _logit(obs.confidence), obs.event_time)
        # Position: inverse-variance weighted centroid (points) or per-vertex
        # weighted average of resampled polylines (road geometry, lane lines).
        pw = w / (obs.accuracy_m ** 2)
        if obs.geometry:
            g = resample(obs.geometry)
            if tr.geometry is None:
                tr.geometry = g
            else:
                if polyline_distance_m(tr.geometry, g)[1]:
                    g = g[::-1]                       # traced in the other direction
                W = tr.pos_weight
                tr.geometry = [((a[0] * W + b[0] * pw) / (W + pw), (a[1] * W + b[1] * pw) / (W + pw))
                               for a, b in zip(tr.geometry, g)]
            tr.lat, tr.lon = midpoint(tr.geometry)
        else:
            a_lat, a_lon = obs.anchor
            tr.lat = (tr.lat * tr.pos_weight + a_lat * pw) / (tr.pos_weight + pw)
            tr.lon = (tr.lon * tr.pos_weight + a_lon * pw) / (tr.pos_weight + pw)
        tr.pos_weight += pw
        if tr.heading is None:
            tr.heading = obs.heading
        if tr.lane_index is None:
            tr.lane_index = obs.lane_index
        tr.vehicles[obs.vehicle_id] = max(obs.event_time, last or 0.0)
        for k, v in obs.attributes.items():
            prev = tr.opinions[k].get(obs.vehicle_id)
            if prev is None or obs.event_time >= prev[2]:
                tr.opinions[k][obs.vehicle_id] = (v, w, obs.event_time)
        tr.first_seen = min(tr.first_seen, obs.event_time)
        tr.last_seen = max(tr.last_seen, obs.event_time)
        tr.remember(obs)
        return self._decide(tr, now, obs.event_time)

    def _negative(self, obs: Observation, tile: str, now: float) -> List[Proposal]:
        tr = None
        if obs.target_feature_id:
            tid = self.by_feature.get(obs.target_feature_id)
            tr = self.tracks.get(tid) if tid else None
        if tr is None:
            tr = self._associate(obs, tile, use_heading=False)
        if tr is None:
            self.counters["negative_unmatched"] += 1
            return []
        if obs.event_time < tr.last_seen:
            # Someone saw it *after* this negative was captured: superseded.
            self.counters["negative_superseded"] += 1
            return []
        last = tr.neg_vehicles.get(obs.vehicle_id)
        if last is not None and abs(obs.event_time - last) < tr.policy.pass_window_s:
            self.counters["redundant_same_pass"] += 1
            return []
        w = self.trust(obs.vehicle_id)
        tr.add_evidence(-w * tr.policy.neg_weight * obs.confidence, obs.event_time)
        tr.neg_vehicles[obs.vehicle_id] = obs.event_time
        tr.remember(obs)
        return self._decide(tr, now, obs.event_time)

    # -------------------------------------------------------------- decisions
    def _resolve_attrs(self, tr: Track, for_update: bool) -> Dict[str, str]:
        result = dict(tr.published_attrs)
        for key, by_vehicle in tr.opinions.items():
            if key in tr.pinned_attrs:
                continue
            if not by_vehicle:
                continue
            newest = max(o[2] for o in by_vehicle.values())
            weight: Dict[str, float] = defaultdict(float)
            count: Dict[str, int] = defaultdict(int)
            for value, w, t in by_vehicle.values():
                if t >= newest - tr.policy.attr_window_s:
                    weight[value] += w
                    count[value] += 1
            winner = max(weight, key=lambda v: (weight[v], v))
            current = tr.published_attrs.get(key)
            if not for_update or current is None:
                result[key] = winner
            elif winner != current \
                    and weight[winner] >= ATTR_CHANGE_MARGIN * weight.get(current, 0.0) \
                    and count[winner] >= tr.policy.confirm_min_vehicles:
                result[key] = winner
        if tr.lane_index is not None:
            result["lane_index"] = str(tr.lane_index)      # lane-level features
        result.update(tr.pinned_attrs)
        return result

    def _proposal(self, tr: Track, change: ChangeType, status: FeatureStatus,
                  attrs: Dict[str, str], conf: float, t: float, reason: str) -> Proposal:
        tr.seq += 1
        if tr.feature_id is None:
            tr.feature_id = "f-" + _h(tr.track_id)
            self.by_feature[tr.feature_id] = tr.track_id
        self.counters[f"proposal_{change.value.lower()}"] += 1
        return Proposal(
            proposal_id="p-" + _h(tr.track_id, str(tr.seq)), tile_id=tr.tile_id,
            feature_id=tr.feature_id, change_type=change, type=tr.type,
            lifecycle=tr.policy.lifecycle, status=status, lat=tr.lat, lon=tr.lon,
            attributes=attrs, confidence=round(conf, 4), event_time=t,
            first_seen=tr.first_seen, last_seen=tr.last_seen,
            evidence=list(tr.evidence), trace_ids=list(tr.trace_ids),
            reason=reason, decided_by=RULE_VERSION, track_id=tr.track_id,
            geometry=[(round(a, 7), round(b, 7)) for a, b in tr.geometry] if tr.geometry else None)

    def _decide(self, tr: Track, now: float, cause_t: float) -> List[Proposal]:
        pol = tr.policy
        l_now = tr.l_at(now)
        conf = _sigmoid(l_now)
        n = len(tr.vehicles)
        quorum = l_now >= pol.confirm_l and n >= pol.confirm_min_vehicles

        if tr.status is None:
            status = None
            if quorum:
                status, why = FeatureStatus.CONFIRMED, f"confirmed by {n} vehicles"
            elif pol.provisional_l is not None and l_now >= pol.provisional_l \
                    and n >= pol.provisional_min_vehicles:
                status, why = FeatureStatus.PROVISIONAL, "provisional (safety fast-path)"
            if status is None:
                return []
            attrs = self._resolve_attrs(tr, for_update=False)
            tr.status, tr.published_attrs = status, attrs
            tr.published_lat, tr.published_lon = tr.lat, tr.lon
            tr.published_geometry = tr.geometry
            if status == FeatureStatus.CONFIRMED:
                self._reward(tr)
            return [self._proposal(tr, ChangeType.CREATE, status, attrs, conf, cause_t, why)]

        if l_now <= pol.retire_l:
            return [self._retire(tr, cause_t, conf, "evidence below retire threshold")]

        reasons = []
        status = tr.status
        if status == FeatureStatus.PROVISIONAL and quorum:
            status = FeatureStatus.CONFIRMED
            reasons.append(f"confirmed by {n} vehicles")
            self._reward(tr)
        attrs = self._resolve_attrs(tr, for_update=True)
        if attrs != tr.published_attrs:
            reasons.append(f"attributes {tr.published_attrs} -> {attrs}")
        if tr.geometry and tr.published_geometry:
            moved = polyline_distance_m(tr.geometry, tr.published_geometry)[0]
        else:
            moved = haversine_m(tr.lat, tr.lon, tr.published_lat, tr.published_lon)
        if moved > pol.move_update_m:
            reasons.append("geometry refined")
        if not reasons:
            return []
        tr.status, tr.published_attrs = status, attrs
        tr.published_lat, tr.published_lon = tr.lat, tr.lon
        tr.published_geometry = tr.geometry
        return [self._proposal(tr, ChangeType.UPDATE, status, attrs, conf, cause_t,
                               "; ".join(reasons))]

    def _retire(self, tr: Track, t: float, conf: float, reason: str) -> Proposal:
        p = self._proposal(tr, ChangeType.RETIRE, FeatureStatus.RETIRED,
                           tr.published_attrs, conf, t, reason)
        self._drop(tr, tombstone_at=t)
        return p

    # ------------------------------------------------------------------ tick
    def tick(self, now: float) -> List[Proposal]:
        out: List[Proposal] = []
        for tr in list(self.tracks.values()):
            pol = tr.policy
            if tr.status is None:
                if now - tr.last_seen > pol.candidate_ttl_s:
                    self._penalise(tr)
                    self.invalidated.append({
                        "track_id": tr.track_id, "type": tr.type.value,
                        "vehicles": sorted(tr.vehicles), "evidence": list(tr.evidence),
                        "reason": "uncorroborated candidate expired"})
                    self.counters["candidates_invalidated"] += 1
                    self._drop(tr, tombstone_at=None)
            elif pol.half_life_s is not None and tr.l_at(now) <= pol.retire_l:
                out.append(self._retire(tr, now, _sigmoid(tr.l_at(now)),
                                        "evidence decayed (not re-observed)"))
        for tile, tombs in list(self.tombstones.items()):
            self.tombstones[tile] = [t for t in tombs
                                     if now - (t.retired_at or 0) < t.policy.tombstone_ttl_s]
        return out

    # -------------------------------------------------------------- override
    def on_override(self, feature_id: str, status: Optional[FeatureStatus],
                    attrs: Optional[Dict[str, str]], now: float) -> None:
        tid = self.by_feature.get(feature_id)
        tr = self.tracks.get(tid) if tid else None
        if tr is None:
            return
        if attrs:
            tr.pinned_attrs.update(attrs)
            tr.published_attrs.update(attrs)
        if status == FeatureStatus.RETIRED:
            self._drop(tr, tombstone_at=now)
        elif status is not None:
            tr.status = status
