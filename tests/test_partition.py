"""A partition is an append-only log with offsets. Order is the only thing it promises."""

from __future__ import annotations

import pytest

from eventstream.partition import Partition


def test_offsets_start_at_zero_and_increase() -> None:
    partition = Partition(topic="orders", index=0)

    first = partition.append(key="k", value="a")
    second = partition.append(key="k", value="b")

    assert (first, second) == (0, 1)
    assert partition.size == 2


def test_reading_from_an_offset_returns_that_record_and_later_ones() -> None:
    partition = Partition(topic="orders", index=0)
    for value in "abc":
        partition.append(key=None, value=value)

    records = partition.read_from(1)

    assert [record.value for record in records] == ["b", "c"]
    assert [record.offset for record in records] == [1, 2]


def test_reading_past_the_end_returns_nothing() -> None:
    partition = Partition(topic="orders", index=0)
    partition.append(key=None, value="a")

    assert partition.read_from(1) == []
    assert partition.read_from(99) == []


def test_reading_a_negative_offset_is_refused() -> None:
    partition = Partition(topic="orders", index=0)

    with pytest.raises(ValueError, match="negative"):
        partition.read_from(-1)


def test_records_carry_their_topic_and_partition() -> None:
    partition = Partition(topic="orders", index=2)
    partition.append(key="k", value="v")

    record = partition.read_from(0)[0]

    assert record.topic == "orders"
    assert record.partition == 2


def test_a_partition_requires_a_non_negative_index() -> None:
    with pytest.raises(ValueError, match="index"):
        Partition(topic="orders", index=-1)
