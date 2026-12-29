"""Push committed map deltas to subscribed vehicles (production: MQTT topics
``tiles/{z}/{x}/{y}`` with QoS 1 and persistent sessions).

Delivery is best-effort; correctness comes from the client side: each delta has
``base_version`` and the vehicle repairs gaps via ``changes_since``.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, Set

from .models import Delta

log = logging.getLogger("crowdmap.distribution")

Deliver = Callable[[Dict[str, Any]], None]


@dataclass
class Subscriber:
    sub_id: str
    deliver: Deliver
    tiles: Set[str] = field(default_factory=set)


class SubscriptionHub:
    def __init__(self) -> None:
        self.subs: Dict[str, Subscriber] = {}
        self.delivered = 0
        self.failed = 0

    def subscribe(self, sub_id: str, deliver: Deliver, tiles: Iterable[str]) -> None:
        sub = self.subs.get(sub_id)
        if sub is None:
            sub = self.subs[sub_id] = Subscriber(sub_id, deliver)
        sub.deliver = deliver
        sub.tiles |= set(tiles)

    def unsubscribe(self, sub_id: str, tiles: Iterable[str] = ()) -> None:
        tiles = set(tiles)
        if not tiles:
            self.subs.pop(sub_id, None)
        elif sub_id in self.subs:
            self.subs[sub_id].tiles -= tiles

    def publish(self, delta: Delta) -> int:
        payload = {"type": "delta", **delta.to_dict()}
        n = 0
        for sub in list(self.subs.values()):
            if delta.tile_id in sub.tiles:
                try:
                    sub.deliver(payload)
                    n += 1
                except Exception:   # a broken client must not stall the pipeline
                    self.failed += 1
                    log.exception("delivery to %s failed; dropping subscriber", sub.sub_id)
                    self.subs.pop(sub.sub_id, None)
        self.delivered += n
        return n
