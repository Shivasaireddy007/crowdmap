"""In-process stand-in for a Kafka topic.

Keeps the semantics the design relies on:
  * records with the same key (tile_id) land in the same partition -> per-tile order
  * consumers track committed offsets per partition
  * the log is retained, so a consumer can rewind and *replay* (recovery, reprocessing)
"""
from __future__ import annotations

import zlib
from typing import Callable, Dict, Generic, List, Tuple, TypeVar

T = TypeVar("T")


class PartitionedLog(Generic[T]):
    def __init__(self, name: str, partitions: int = 16) -> None:
        self.name = name
        self.partitions: List[List[Tuple[str, T]]] = [[] for _ in range(partitions)]
        self.offsets: Dict[str, List[int]] = {}

    def partition_for(self, key: str) -> int:
        return zlib.crc32(key.encode()) % len(self.partitions)

    def produce(self, key: str, value: T) -> Tuple[int, int]:
        p = self.partition_for(key)
        self.partitions[p].append((key, value))
        return p, len(self.partitions[p]) - 1

    def _group(self, group: str) -> List[int]:
        return self.offsets.setdefault(group, [0] * len(self.partitions))

    def consume(self, group: str, handler: Callable[[int, str, T], None],
                max_records: int = 10_000) -> int:
        """Deliver uncommitted records to ``handler``; commit after each record.

        At-least-once: if the handler raises, the offset is not committed and the
        record is redelivered on the next call (handlers must be idempotent).
        """
        offsets = self._group(group)
        n = 0
        for p, records in enumerate(self.partitions):
            while offsets[p] < len(records) and n < max_records:
                key, value = records[offsets[p]]
                handler(p, key, value)
                offsets[p] += 1
                n += 1
        return n

    def lag(self, group: str) -> int:
        offsets = self._group(group)
        return sum(len(r) - o for r, o in zip(self.partitions, offsets))

    def rewind(self, group: str) -> None:
        self.offsets[group] = [0] * len(self.partitions)

    def size(self) -> int:
        return sum(len(r) for r in self.partitions)
