"""One partition: an append-only sequence of records with offsets.

A partition promises exactly two things: offsets start at zero and increase by one, and a
reader starting at an offset sees every record from there on, in order. Everything else in
the system — ordering guarantees, consumer positions, replication — is built on that.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: str | None
    value: str


class Partition:
    def __init__(self, topic: str, index: int) -> None:
        if index < 0:
            raise ValueError("partition index must not be negative")
        self.topic = topic
        self.index = index
        self._records: list[Record] = []

    @property
    def size(self) -> int:
        return len(self._records)

    @property
    def next_offset(self) -> int:
        return len(self._records)

    def append(self, key: str | None, value: str) -> int:
        offset = self.next_offset
        self._records.append(
            Record(topic=self.topic, partition=self.index, offset=offset, key=key, value=value)
        )
        return offset

    def read_from(self, offset: int) -> list[Record]:
        if offset < 0:
            raise ValueError("offset must not be negative")
        return self._records[offset:]
