from __future__ import annotations

import itertools
from typing import Dict

import pytest

from crowdmap.auth import Principal
from crowdmap.geo import offset
from crowdmap.models import Observation
from crowdmap.pipeline import Pipeline
from crowdmap.policy import FeatureType
from crowdmap.simulator import CENTER, T0, SimClock


class Harness:
    def __init__(self, tmp_path=None) -> None:
        self.clock = SimClock(T0)
        self.db = str(tmp_path / "map.db") if tmp_path else ":memory:"
        self.pipe = Pipeline(db_path=self.db, clock=self.clock)
        self._seq: Dict[str, itertools.count] = {}

    def at(self, seconds: float) -> None:
        self.clock.set(T0 + seconds)

    def obs(self, vehicle: str, type: FeatureType, lat: float, lon: float, **kw) -> Observation:
        seq = self._seq.setdefault(vehicle, itertools.count(1))
        kw.setdefault("confidence", 0.9)
        kw.setdefault("event_time", self.clock())
        return Observation(vehicle_id=vehicle, seq_no=kw.pop("seq_no", next(seq)),
                           lat=lat, lon=lon, type=type, **kw)

    def send(self, *observations: Observation):
        by_vehicle: Dict[str, list] = {}
        for o in observations:
            by_vehicle.setdefault(o.vehicle_id, []).append(o)
        acks = [self.pipe.ingest(batch, Principal(v)) for v, batch in by_vehicle.items()]
        deltas = self.pipe.pump()
        return acks[0] if len(acks) == 1 else acks, deltas

    def features(self, type: FeatureType = None, **kw):
        f = self.pipe.store.features_in_bbox(CENTER[1] - .05, CENTER[0] - .05,
                                             CENTER[1] + .05, CENTER[0] + .05, **kw)
        return [x for x in f if type is None or x["type"] == type.value]


@pytest.fixture
def h() -> Harness:
    return Harness()


@pytest.fixture
def here():
    return offset(*CENTER, 0, 100)
