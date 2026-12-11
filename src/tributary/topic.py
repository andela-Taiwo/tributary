"""A topic: a fixed set of partitions and the routing rule that picks one.

Routing is a pure function of the key's UTF-8 bytes, so the same key always lands in the same
partition and therefore keeps its order. Python's built-in `hash()` would not do: it is
salted per process, so routing would change when the broker restarted.

Records without a key are spread round-robin, per topic. That is stated rather than hidden:
they have no ordering relationship to each other.
"""

from __future__ import annotations

import hashlib

from tributary.partition import Partition, Record


class UnknownPartitionError(Exception):
    """The partition index is outside this topic."""


class Topic:
    def __init__(self, name: str, partitions: int) -> None:
        if partitions < 1:
            raise ValueError("a topic needs at least one partition")
        self.name = name
        self.partitions = [Partition(topic=name, index=index) for index in range(partitions)]
        self._round_robin = 0

    def partition_for(self, key: str) -> int:
        digest = hashlib.sha256(_utf8(key)).digest()
        return int.from_bytes(digest[:8], "big") % len(self.partitions)

    def partition(self, index: int) -> Partition:
        if not 0 <= index < len(self.partitions):
            raise UnknownPartitionError(f"partition {index} does not exist on topic {self.name!r}")
        return self.partitions[index]

    def append(self, key: str | None, value: str) -> Record:
        if key is None:
            index = self._round_robin % len(self.partitions)
            self._round_robin += 1
        else:
            index = self.partition_for(key)
        offset = self.partitions[index].append(key=key, value=value)
        return Record(topic=self.name, partition=index, offset=offset, key=key, value=value)

    def read_from(self, partition: int, offset: int) -> list[Record]:
        return self.partition(partition).read_from(offset)


def _utf8(key: str) -> bytes:
    try:
        return key.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"key must be valid UTF-8: {exc.reason}") from exc
