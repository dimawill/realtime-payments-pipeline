"""A tiny in-process, Kafka-shaped log: partitioned, append-only, offset-tracked.

This is NOT Kafka. It reproduces the semantics the pipeline relies on (keyed
partitioning, per-partition ordering, consumer offsets, a dead-letter topic) so the
PoC runs anywhere with zero infrastructure. Swapping in a real broker means
implementing `produce` and `Consumer.poll` against it; the pipeline code would not change.
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: str
    value: dict


class Broker:
    def __init__(self, partitions: int = 4):
        self.partitions = partitions
        self._topics: dict[str, list[list[Record]]] = {}

    def _topic(self, name: str) -> list[list[Record]]:
        if name not in self._topics:
            self._topics[name] = [[] for _ in range(self.partitions)]
        return self._topics[name]

    def produce(self, topic: str, key: str, value: dict) -> Record:
        # crc32, not hash(): Python's str hash is randomised per process.
        partition = zlib.crc32(key.encode()) % self.partitions
        log = self._topic(topic)[partition]
        rec = Record(topic, partition, len(log), key, value)
        log.append(rec)
        return rec

    def end_offsets(self, topic: str) -> list[int]:
        return [len(p) for p in self._topic(topic)]


class Consumer:
    """Single-member consumer group: reads every partition, tracks its own offsets."""

    def __init__(self, broker: Broker, topic: str):
        self._broker = broker
        self._topic = topic
        self.offsets = [0] * broker.partitions

    def poll(self, max_records: int = 500) -> list[Record]:
        out: list[Record] = []
        log = self._broker._topic(self._topic)
        progressed = True
        while len(out) < max_records and progressed:
            progressed = False
            for p, part in enumerate(log):
                if self.offsets[p] < len(part) and len(out) < max_records:
                    out.append(part[self.offsets[p]])
                    self.offsets[p] += 1
                    progressed = True
        return out

    def lag(self) -> int:
        ends = self._broker.end_offsets(self._topic)
        return sum(e - o for e, o in zip(ends, self.offsets))
