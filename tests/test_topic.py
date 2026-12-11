"""A topic spreads records over partitions. The same key must always land in the same one."""

from __future__ import annotations

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from tributary.topic import Topic, UnknownPartitionError


def test_a_topic_creates_its_partitions() -> None:
    topic = Topic(name="orders", partitions=3)

    assert len(topic.partitions) == 3


def test_a_topic_needs_at_least_one_partition() -> None:
    with pytest.raises(ValueError, match="partition"):
        Topic(name="orders", partitions=0)


def test_a_key_always_routes_to_the_same_partition() -> None:
    topic = Topic(name="orders", partitions=4)

    first = topic.append(key="customer-42", value="a")
    second = topic.append(key="customer-42", value="b")

    assert first.partition == second.partition


def test_keys_spread_across_partitions() -> None:
    topic = Topic(name="orders", partitions=4)

    partitions = {topic.append(key=f"k{i}", value="v").partition for i in range(50)}

    assert len(partitions) > 1, "routing must not put everything in one partition"


def test_a_record_without_a_key_is_appended_to_the_next_partition() -> None:
    topic = Topic(name="orders", partitions=3)

    assigned = [topic.append(key=None, value="v").partition for _ in range(4)]

    assert assigned == [0, 1, 2, 0]


def test_reading_a_partition_uses_its_own_offsets() -> None:
    topic = Topic(name="orders", partitions=2)
    topic.append(key="a", value="first")
    topic.append(key="b", value="second")

    total = sum(len(topic.read_from(index, 0)) for index in range(2))

    assert total == 2


@settings(max_examples=50, deadline=None)
@given(
    events=st.lists(
        st.tuples(st.sampled_from(["a", "b", "c", "d"]), st.text(max_size=10)),
        min_size=1,
        max_size=40,
    )
)
def test_a_keys_records_stay_in_order_in_one_partition(events: list[tuple[str, str]]) -> None:
    """The guarantee the whole system rests on: per-key order is preserved."""
    topic = Topic(name="orders", partitions=4)

    for key, value in events:
        topic.append(key=key, value=value)

    for key in {key for key, _ in events}:
        seen: list[str] = []
        for partition in topic.partitions:
            seen.extend(record.value for record in partition.read_from(0) if record.key == key)
        expected = [value for event_key, value in events if event_key == key]
        assert seen == expected, f"key {key} lost its order"


def test_a_negative_partition_index_is_refused_and_does_not_read_another_partition() -> None:
    """Planted bug 2: Python lists accept negative indexes, so this read the last partition."""
    topic = Topic(name="orders", partitions=3)
    topic.append(key="a", value="only-record")

    with pytest.raises(UnknownPartitionError, match="partition -1"):
        topic.read_from(-1, 0)


def test_a_key_that_is_not_valid_utf8_is_refused_at_produce_time() -> None:
    """Found in review: routing a lone surrogate raised UnicodeEncodeError from hashing."""
    topic = Topic(name="orders", partitions=2)

    with pytest.raises(ValueError, match="UTF-8"):
        topic.append(key="\ud800", value="v")


def test_routing_is_stable_across_processes() -> None:
    """Planted bug 1: Python's `hash()` is salted per process, so routing would change on restart.

    The golden values are computed from SHA-256, not from the code under test, so a salted
    hash fails here even though it would pass a same-process round-trip.
    """
    topic = Topic(name="orders", partitions=4)

    assert topic.partition_for("customer-42") == 1
    assert topic.partition_for("order-7") == 3


def test_keyless_round_robin_is_independent_per_topic() -> None:
    """Planted bug 12: round-robin state shared across topics skews every topic's spread."""
    first = Topic(name="orders", partitions=3)
    second = Topic(name="payments", partitions=3)

    one = second.append(key=None, value="x").partition
    first.append(key=None, value="a")
    two = second.append(key=None, value="y").partition

    assert one == 0, "a new topic's round-robin starts at partition 0"
    assert two == 1, "another topic's appends must not advance this topic's rotation"
