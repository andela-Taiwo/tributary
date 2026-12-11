"""A topic: a fixed set of partitions and the routing rule that picks one.

Routing is a pure function of the key, so the same key always lands in the same partition and
therefore keeps its order. Records without a key are spread round-robin, which is stated
rather than hidden: they have no ordering relationship to each other.
"""

from __future__ import annotations

import hashlib

from eventstream.partition import Partition, Record


class Topic:
    def __init__(self, name: str, partitions: int) -> None:
        if partitions < 1:
            raise ValueError("a topic needs at least one partition")
        self.name = name
        self.partitions = [Partition(topic=name, index=index) for index in range(partitions)]
        self._round_robin = 0

    def partition_for(self, key: str) -> int:
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        return int.from_bytes(digest[:8], "big") % len(self.partitions)

    def append(self, key: str | None, value: str) -> Record:
        if key is None:
            index = self._round_robin % len(self.partitions)
            self._round_robin += 1
        else:
            index = self.partition_for(key)
        partition = self.partitions[index]
        offset = partition.append(key=key, value=value)
        return Record(topic=self.name, partition=index, offset=offset, key=key, value=value)

    def read_from(self, partition: int, offset: int) -> list[Record]:
        return self.partitions[partition].read_from(offset)
