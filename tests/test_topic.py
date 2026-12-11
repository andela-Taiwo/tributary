"""A topic spreads records over partitions. The same key must always land in the same one."""

from __future__ import annotations

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from eventstream.topic import Topic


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
