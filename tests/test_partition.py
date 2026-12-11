"""A partition is an append-only log with offsets. Order is the only thing it promises."""

from __future__ import annotations

import pytest

from tributary.partition import OffsetOutOfRangeError, OffsetTooOldError, Partition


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


def test_reading_at_the_end_returns_nothing() -> None:
    partition = Partition(topic="orders", index=0)
    partition.append(key=None, value="a")

    assert partition.read_from(1) == []


def test_reading_beyond_the_end_is_refused() -> None:
    partition = Partition(topic="orders", index=0)
    partition.append(key=None, value="a")

    with pytest.raises(OffsetOutOfRangeError, match="out of range"):
        partition.read_from(2)


def test_a_read_can_be_limited() -> None:
    partition = Partition(topic="orders", index=0)
    for value in "abcd":
        partition.append(key=None, value=value)

    assert [record.value for record in partition.read_from(1, max_records=2)] == ["b", "c"]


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


def test_offsets_survive_truncation_of_the_start_of_the_log() -> None:
    """Offsets are identities, not list positions (planted bug 3)."""
    partition = Partition(topic="orders", index=0)
    for value in "abcd":
        partition.append(key=None, value=value)

    partition.truncate_before(2)

    assert partition.size == 2
    assert partition.next_offset == 4, "a record must keep its offset after earlier ones go"
    assert [record.offset for record in partition.read_from(2)] == [2, 3]


def test_reading_an_offset_before_the_start_is_too_old_not_empty() -> None:
    """Planted bug 4: a truncated offset must not read as an empty log."""
    partition = Partition(topic="orders", index=0)
    for value in "abc":
        partition.append(key=None, value=value)
    partition.truncate_before(2)

    with pytest.raises(OffsetTooOldError, match="too old"):
        partition.read_from(1)


def test_truncating_before_an_offset_past_the_end_is_refused() -> None:
    partition = Partition(topic="orders", index=0)
    partition.append(key=None, value="a")

    with pytest.raises(ValueError, match="beyond"):
        partition.truncate_before(5)
