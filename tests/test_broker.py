"""The broker API: create, describe, produce, fetch, with validation that refuses bad reads."""

from __future__ import annotations

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from tributary.broker import (
    Broker,
    OffsetOutOfRangeError,
    TopicAlreadyExistsError,
    UnknownPartitionError,
    UnknownTopicError,
)
from tributary.partition import OffsetTooOldError


def broker() -> Broker:
    b = Broker()
    b.create_topic("orders", partitions=3)
    return b


def test_a_topic_can_be_created_and_described() -> None:
    b = broker()

    assert b.describe("orders").partitions == 3
    assert b.topics() == ["orders"]


def test_creating_the_same_topic_twice_is_idempotent() -> None:
    b = broker()

    b.create_topic("orders", partitions=3)

    assert b.topics() == ["orders"]


def test_recreating_a_topic_with_a_different_partition_count_is_refused() -> None:
    b = broker()

    with pytest.raises(TopicAlreadyExistsError, match="orders"):
        b.create_topic("orders", partitions=4)


def test_produce_returns_the_record_with_its_offset() -> None:
    b = broker()

    record = b.produce("orders", key="customer-1", value="created")

    assert (record.topic, record.offset, record.value) == ("orders", 0, "created")


def test_fetch_returns_records_from_an_offset() -> None:
    b = broker()
    for value in ("a", "b", "c"):
        b.produce("orders", key="k", value=value)
    partition = b.describe("orders").partitions_for("k")

    assert [record.value for record in b.fetch("orders", partition, offset=1)] == ["b", "c"]


def test_fetching_at_the_end_returns_nothing() -> None:
    b = broker()
    b.produce("orders", key="k", value="a")
    description = b.describe("orders")
    partition = description.partitions_for("k")

    assert b.fetch("orders", partition, offset=description.end_offset(partition)) == []


def test_fetching_beyond_the_end_is_an_error_not_an_empty_list() -> None:
    b = broker()
    b.produce("orders", key="k", value="a")
    partition = b.describe("orders").partitions_for("k")

    with pytest.raises(OffsetOutOfRangeError, match="out of range"):
        b.fetch("orders", partition, offset=99)


def test_fetching_an_offset_that_retention_removed_is_too_old() -> None:
    b = broker()
    for value in "abc":
        b.produce("orders", key="k", value=value)
    partition = b.describe("orders").partitions_for("k")
    b.truncate_before("orders", partition, 2)

    with pytest.raises(OffsetTooOldError, match="too old"):
        b.fetch("orders", partition, offset=1)


def test_fetch_limits_the_batch() -> None:
    b = broker()
    for value in "abcd":
        b.produce("orders", key="k", value=value)
    partition = b.describe("orders").partitions_for("k")

    assert len(b.fetch("orders", partition, offset=0, max_records=2)) == 2


def test_max_records_must_be_positive() -> None:
    b = broker()

    with pytest.raises(ValueError, match="max_records"):
        b.fetch("orders", 0, offset=0, max_records=0)


def test_an_unknown_topic_is_refused_on_produce_and_fetch() -> None:
    b = Broker()

    with pytest.raises(UnknownTopicError, match="missing"):
        b.produce("missing", key="k", value="v")
    with pytest.raises(UnknownTopicError, match="missing"):
        b.fetch("missing", 0, offset=0)


def test_a_partition_that_does_not_exist_is_refused_and_never_reads_another() -> None:
    """Review defect 11: a bad partition index must not fall through to a neighbour."""
    b = broker()
    b.produce("orders", key=None, value="in-partition-0")

    with pytest.raises(UnknownPartitionError, match="partition 9"):
        b.fetch("orders", 9, offset=0)
    with pytest.raises(UnknownPartitionError, match="partition -1"):
        b.fetch("orders", -1, offset=0)


def test_end_offsets_are_reported_per_partition() -> None:
    b = broker()
    b.produce("orders", key=None, value="a")
    b.produce("orders", key=None, value="b")

    assert b.describe("orders").end_offsets() == [1, 1, 0]


@settings(max_examples=25, deadline=None)
@given(values=st.lists(st.text(min_size=1, max_size=12), min_size=1, max_size=30))
def test_everything_produced_on_one_key_is_fetched_in_order(values: list[str]) -> None:
    b = broker()
    for value in values:
        b.produce("orders", key="one-key", value=value)
    partition = b.describe("orders").partitions_for("one-key")

    fetched = b.fetch("orders", partition, offset=0, max_records=1000)

    assert [record.value for record in fetched] == values
