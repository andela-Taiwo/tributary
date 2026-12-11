"""The broker: the API the rest of the system talks to.

It owns topics, routes produce to a partition, serves fetches, and validates every request
before touching a log. The validation is not defensive noise: a fetch for a partition that
does not exist, or an offset that retention removed, must be an error with a name. Answering
it with an empty list or another partition's records is how a consumer ends up silently
processing the wrong thing.
"""

from __future__ import annotations

from dataclasses import dataclass

from tributary.partition import OffsetTooOldError, Record
from tributary.topic import Topic, UnknownPartitionError

__all__ = [
    "Broker",
    "OffsetOutOfRangeError",
    "OffsetTooOldError",
    "TopicAlreadyExistsError",
    "TopicDescription",
    "UnknownPartitionError",
    "UnknownTopicError",
]


class UnknownTopicError(Exception):
    """No topic with that name exists."""


class TopicAlreadyExistsError(Exception):
    """A topic exists with a different shape."""


class OffsetOutOfRangeError(Exception):
    """The offset is past the end of the log."""


@dataclass(frozen=True, slots=True)
class TopicDescription:
    name: str
    partitions: int
    _topic: Topic

    def end_offsets(self) -> list[int]:
        return [partition.next_offset for partition in self._topic.partitions]

    def end_offset(self, partition: int) -> int:
        return self._topic.partition(partition).next_offset

    def partitions_for(self, key: str) -> int:
        return self._topic.partition_for(key)


class Broker:
    def __init__(self) -> None:
        self._topics: dict[str, Topic] = {}

    def create_topic(self, name: str, partitions: int) -> TopicDescription:
        existing = self._topics.get(name)
        if existing is not None:
            if len(existing.partitions) != partitions:
                raise TopicAlreadyExistsError(
                    f"topic {name!r} exists with {len(existing.partitions)} partitions, "
                    f"not {partitions}"
                )
            return self.describe(name)
        topic = Topic(name=name, partitions=partitions)
        self._topics[name] = topic
        return self.describe(name)

    def topics(self) -> list[str]:
        return sorted(self._topics)

    def describe(self, name: str) -> TopicDescription:
        topic = self._require(name)
        return TopicDescription(name=name, partitions=len(topic.partitions), _topic=topic)

    def produce(self, topic: str, key: str | None, value: str) -> Record:
        return self._require(topic).append(key=key, value=value)

    def fetch(
        self, topic: str, partition: int, offset: int, max_records: int = 500
    ) -> list[Record]:
        if max_records < 1:
            raise ValueError("max_records must be at least 1")
        if offset < 0:
            raise ValueError("offset must not be negative")

        log = self._require(topic).partition(partition)
        if offset > log.next_offset:
            raise OffsetOutOfRangeError(
                f"offset {offset} is out of range for partition {partition} "
                f"(end is {log.next_offset})"
            )
        return log.read_from(offset)[:max_records]

    def truncate_before(self, topic: str, partition: int, offset: int) -> None:
        """Retention's entry point; milestone 6 drives it from configuration."""
        self._require(topic).partition(partition).truncate_before(offset)

    def _require(self, name: str) -> Topic:
        topic = self._topics.get(name)
        if topic is None:
            raise UnknownTopicError(f"no topic named {name!r}")
        return topic
