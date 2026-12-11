"""One partition: an append-only sequence of records with offsets.

A record's offset is its identity. It does not change when earlier records are removed, which
is why the partition tracks a base offset rather than deriving offsets from list positions:
retention later will drop the front of the log, and a consumer that was reading there must be
told "too old", not silently handed different records.
"""

from __future__ import annotations

from dataclasses import dataclass


class OffsetTooOldError(Exception):
    """The requested offset has been truncated away."""


class OffsetOutOfRangeError(Exception):
    """The offset is past the end of the log."""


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
        self._base_offset = 0

    @property
    def base_offset(self) -> int:
        """The offset of the oldest record still held."""
        return self._base_offset

    @property
    def next_offset(self) -> int:
        """The offset the next append will receive."""
        return self._base_offset + len(self._records)

    @property
    def size(self) -> int:
        return len(self._records)

    def append(self, key: str | None, value: str) -> int:
        offset = self.next_offset
        self._records.append(
            Record(topic=self.topic, partition=self.index, offset=offset, key=key, value=value)
        )
        return offset

    def read_from(self, offset: int, max_records: int | None = None) -> list[Record]:
        """Records from `offset` on, at most `max_records` of them.

        Reading at the end is empty: nothing has been written there yet. Reading beyond the end
        is refused, because no record can ever have that offset and an empty answer would hide
        a consumer bug.
        """
        if offset < 0:
            raise ValueError("offset must not be negative")
        if offset < self._base_offset:
            raise OffsetTooOldError(
                f"offset {offset} is too old; the log starts at {self._base_offset}"
            )
        if offset > self.next_offset:
            raise OffsetOutOfRangeError(
                f"offset {offset} is out of range for partition {self.index} "
                f"(end is {self.next_offset})"
            )
        start = offset - self._base_offset
        end = None if max_records is None else start + max_records
        return self._records[start:end]

    def truncate_before(self, offset: int) -> None:
        """Drop records older than `offset`. Their offsets are never reused."""
        if offset > self.next_offset:
            raise ValueError(f"cannot truncate beyond the end of the log ({self.next_offset})")
        if offset <= self._base_offset:
            return
        removed = offset - self._base_offset
        del self._records[:removed]
        self._base_offset = offset
