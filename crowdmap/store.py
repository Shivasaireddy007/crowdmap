"""Trusted map state + full history (production: PostgreSQL/PostGIS).

``apply()`` is the single-writer commit for one proposal. In ONE transaction it:
  * upserts the current feature row,
  * appends an immutable feature_versions row (audit: evidence, rule, reason),
  * increments the tile's monotonic version,
  * appends to tile_changes (the transactional outbox / delta log).
A unique proposal_id makes it idempotent, so replays never double-apply.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from typing import Any, Dict, Iterable, List, Optional

from .models import Delta, FeatureStatus, Proposal

SCHEMA = """
CREATE TABLE IF NOT EXISTS features (
  feature_id TEXT PRIMARY KEY,
  track_id TEXT NOT NULL,
  type TEXT NOT NULL,
  lifecycle TEXT NOT NULL,
  status TEXT NOT NULL,
  tile_id TEXT NOT NULL,
  lat REAL NOT NULL,
  lon REAL NOT NULL,
  attributes TEXT NOT NULL,
  geometry TEXT,              -- polyline JSON (PostGIS: GEOGRAPHY(LINESTRING))
  confidence REAL NOT NULL,
  version INTEGER NOT NULL,
  valid_from REAL NOT NULL,
  valid_to REAL,
  last_observed_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_features_tile ON features(tile_id, status);
CREATE INDEX IF NOT EXISTS ix_features_lat_lon ON features(lat, lon);  -- GiST in PostGIS

CREATE TABLE IF NOT EXISTS feature_versions (
  feature_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  change_type TEXT NOT NULL,
  status TEXT NOT NULL,
  snapshot TEXT NOT NULL,
  proposal_id TEXT NOT NULL UNIQUE,
  evidence TEXT NOT NULL,
  trace_ids TEXT NOT NULL,
  reason TEXT NOT NULL,
  decided_by TEXT NOT NULL,
  tile_id TEXT NOT NULL,
  tile_version INTEGER NOT NULL,
  committed_at REAL NOT NULL,
  PRIMARY KEY (feature_id, version)
);
CREATE INDEX IF NOT EXISTS ix_fv_committed ON feature_versions(committed_at);

CREATE TABLE IF NOT EXISTS tile_versions (
  tile_id TEXT PRIMARY KEY,
  version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS tile_changes (
  tile_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  feature_id TEXT NOT NULL,
  change_type TEXT NOT NULL,
  payload TEXT NOT NULL,
  committed_at REAL NOT NULL,
  PRIMARY KEY (tile_id, version)
);
"""

_FEATURE_COLS = ("feature_id, track_id, type, lifecycle, status, tile_id, lat, lon, attributes, "
                 "geometry, confidence, version, valid_from, valid_to, last_observed_at, updated_at")


def _feature_row(row: sqlite3.Row) -> Dict[str, Any]:
    d = dict(row)
    d["attributes"] = json.loads(d["attributes"])
    d["geometry"] = json.loads(d["geometry"]) if d["geometry"] else None
    return d


class MapStore:
    def __init__(self, path: str = ":memory:") -> None:
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(SCHEMA)
        self._lock = threading.Lock()

    # ------------------------------------------------------------- writes
    def apply(self, p: Proposal, now: float) -> Optional[Delta]:
        with self._lock, self._conn:
            c = self._conn
            if c.execute("SELECT 1 FROM feature_versions WHERE proposal_id=?",
                         (p.proposal_id,)).fetchone():
                return None                                   # idempotent replay
            cur = c.execute(f"SELECT {_FEATURE_COLS} FROM features WHERE feature_id=?",
                            (p.feature_id,)).fetchone()
            version = (cur["version"] if cur else 0) + 1
            valid_from = cur["valid_from"] if cur else p.first_seen
            valid_to = p.event_time if p.status == FeatureStatus.RETIRED else None
            track_id = p.track_id or (cur["track_id"] if cur else "")
            geometry = [list(pt) for pt in p.geometry] if p.geometry else \
                (json.loads(cur["geometry"]) if cur and cur["geometry"] else None)
            feature = {
                "feature_id": p.feature_id, "track_id": track_id, "type": p.type.value,
                "lifecycle": p.lifecycle.value, "status": p.status.value,
                "tile_id": p.tile_id, "lat": p.lat, "lon": p.lon,
                "attributes": p.attributes, "geometry": geometry, "confidence": p.confidence,
                "version": version, "valid_from": valid_from, "valid_to": valid_to,
                "last_observed_at": p.last_seen, "updated_at": now,
            }
            c.execute(
                f"INSERT OR REPLACE INTO features ({_FEATURE_COLS}) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (p.feature_id, track_id, p.type.value, p.lifecycle.value, p.status.value,
                 p.tile_id, p.lat, p.lon, json.dumps(p.attributes, sort_keys=True),
                 json.dumps(geometry) if geometry else None, p.confidence, version, valid_from, valid_to, p.last_seen, now))
            c.execute("INSERT OR IGNORE INTO tile_versions(tile_id, version) VALUES (?, 0)",
                      (p.tile_id,))
            c.execute("UPDATE tile_versions SET version = version + 1 WHERE tile_id=?",
                      (p.tile_id,))
            tile_version = c.execute("SELECT version FROM tile_versions WHERE tile_id=?",
                                     (p.tile_id,)).fetchone()[0]
            c.execute(
                "INSERT INTO feature_versions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (p.feature_id, version, p.change_type.value, p.status.value,
                 json.dumps(feature, sort_keys=True), p.proposal_id,
                 json.dumps(p.evidence), json.dumps(p.trace_ids), p.reason, p.decided_by,
                 p.tile_id, tile_version, now))
            delta = Delta(tile_id=p.tile_id, version=tile_version,
                          base_version=tile_version - 1, change_type=p.change_type.value,
                          feature=feature, committed_at=now)
            c.execute("INSERT INTO tile_changes VALUES (?,?,?,?,?,?)",
                      (p.tile_id, tile_version, p.feature_id, p.change_type.value,
                       json.dumps(delta.to_dict()), now))
            return delta

    # -------------------------------------------------------------- reads
    def get_feature(self, feature_id: str) -> Optional[Dict[str, Any]]:
        row = self._conn.execute(f"SELECT {_FEATURE_COLS} FROM features WHERE feature_id=?",
                                 (feature_id,)).fetchone()
        return _feature_row(row) if row else None

    def features_in_bbox(self, min_lon: float, min_lat: float, max_lon: float, max_lat: float,
                         types: Optional[Iterable[str]] = None, min_confidence: float = 0.0,
                         include_provisional: bool = True,
                         include_retired: bool = False) -> List[Dict[str, Any]]:
        sql = (f"SELECT {_FEATURE_COLS} FROM features WHERE lat BETWEEN ? AND ? "
               "AND lon BETWEEN ? AND ? AND confidence >= ?")
        args: List[Any] = [min_lat, max_lat, min_lon, max_lon, min_confidence]
        statuses = ["CONFIRMED"] + (["PROVISIONAL"] if include_provisional else []) \
            + (["RETIRED"] if include_retired else [])
        sql += f" AND status IN ({','.join('?' * len(statuses))})"
        args += statuses
        types = list(types or [])
        if types:
            sql += f" AND type IN ({','.join('?' * len(types))})"
            args += types
        return [_feature_row(r) for r in self._conn.execute(sql + " ORDER BY feature_id", args)]

    def active_features(self) -> List[Dict[str, Any]]:
        return [_feature_row(r) for r in self._conn.execute(
            f"SELECT {_FEATURE_COLS} FROM features WHERE status != 'RETIRED'")]

    def tile_version(self, tile_id: str) -> int:
        row = self._conn.execute("SELECT version FROM tile_versions WHERE tile_id=?",
                                 (tile_id,)).fetchone()
        return row[0] if row else 0

    def tile_snapshot(self, tile_id: str) -> Dict[str, Any]:
        with self._lock:   # consistent (version, features) pair
            version = self.tile_version(tile_id)
            feats = [_feature_row(r) for r in self._conn.execute(
                f"SELECT {_FEATURE_COLS} FROM features WHERE tile_id=? AND status != 'RETIRED' "
                "ORDER BY feature_id", (tile_id,))]
        return {"tile_id": tile_id, "version": version, "features": feats}

    def changes_since(self, tile_id: str, since: int, limit: int = 1000) -> List[Dict[str, Any]]:
        return [json.loads(r[0]) for r in self._conn.execute(
            "SELECT payload FROM tile_changes WHERE tile_id=? AND version > ? "
            "ORDER BY version LIMIT ?", (tile_id, since, limit))]

    def history(self, feature_id: str) -> List[Dict[str, Any]]:
        out = []
        for r in self._conn.execute(
                "SELECT * FROM feature_versions WHERE feature_id=? ORDER BY version",
                (feature_id,)):
            d = dict(r)
            for k in ("snapshot", "evidence", "trace_ids"):
                d[k] = json.loads(d[k])
            out.append(d)
        return out

    def as_of(self, min_lon: float, min_lat: float, max_lon: float, max_lat: float,
              ts: float) -> List[Dict[str, Any]]:
        """Time travel: the map exactly as it was known at ``ts``."""
        rows = self._conn.execute(
            "SELECT fv.snapshot FROM feature_versions fv JOIN ("
            "  SELECT feature_id, MAX(version) AS v FROM feature_versions"
            "  WHERE committed_at <= ? GROUP BY feature_id) m "
            "ON fv.feature_id = m.feature_id AND fv.version = m.v", (ts,))
        out = []
        for (snap,) in rows:
            f = json.loads(snap)
            if f["status"] != "RETIRED" and min_lat <= f["lat"] <= max_lat \
                    and min_lon <= f["lon"] <= max_lon:
                out.append(f)
        return sorted(out, key=lambda f: f["feature_id"])

    def count_versions(self) -> int:
        return self._conn.execute("SELECT COUNT(*) FROM feature_versions").fetchone()[0]

    def close(self) -> None:
        self._conn.close()


__all__ = ["MapStore"]
