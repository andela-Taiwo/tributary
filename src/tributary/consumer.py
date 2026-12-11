"""A consumer: fetch, process, commit — in that order, and no other.

The delivery guarantee is at-least-once: a record may be processed twice (if the process dies
between processing and committing) but is never skipped. Two rules make that true:

- the fetch position advances only after the handler returns for that record, and
- the committed offset is always the *next* offset to read, not the last one read.

Committing after every record is deliberately conservative. Batching commits is faster and is
what milestone 5 will do, but it widens the window in which a crash repeats records; this
milestone buys the simplest correct thing.
"""

from __future__ import annotations

from collections.abc import Callable

from tributary.broker import Broker
from tributary.partition import Record

Handler = Callable[[Record], None]


class OffsetStore:
    """Committed offsets, in memory for now; milestone 5 makes them durable.

    A commit is the next offset to read. It never moves backwards: a group that could rewind
    would silently reprocess or (with a reset policy) skip.
    """

    def __init__(self) -> None:
        self._offsets: dict[tuple[str, str, int], int] = {}

    def commit(self, group: str, topic: str, partition: int, offset: int) -> None:
        key = (group, topic, partition)
        current = self._offsets.get(key, 0)
        if offset < current:
            raise ValueError(
                f"offset must not move backwards for {group}/{topic}/{partition}: "
                f"{offset} after {current}"
            )
        self._offsets[key] = offset

    def committed(self, group: str, topic: str, partition: int) -> int:
        return self._offsets.get((group, topic, partition), 0)


class Consumer:
    def __init__(
        self,
        *,
        broker: Broker,
        offsets: OffsetStore,
        group: str,
        topic: str,
        partition: int,
        fetch_size: int = 10,
    ) -> None:
        if fetch_size < 1:
            raise ValueError("fetch_size must be at least 1")
        self._broker = broker
        self._offsets = offsets
        self._group = group
        self._topic = topic
        self._partition = partition
        self._fetch_size = fetch_size
        self._position = offsets.committed(group, topic, partition)

    @property
    def position(self) -> int:
        """The next offset this consumer will fetch."""
        return self._position

    def poll(self) -> list[Record]:
        return self._broker.fetch(
            self._topic, self._partition, offset=self._position, max_records=self._fetch_size
        )

    def run(self, handler: Handler) -> int:
        """Process until the partition is exhausted. Returns how many records were handled.

        A handler that raises stops the run. Everything it completed before raising is
        committed; the record it was handling is not, so a restart repeats it rather than
        skipping it.
        """
        processed = 0
        while True:
            batch = self.poll()
            if not batch:
                return processed
            for record in batch:
                handler(record)
                self._position = record.offset + 1
                self._offsets.commit(self._group, self._topic, self._partition, self._position)
                processed += 1
