"""Consumers: process, then commit. The guarantee is at-least-once — never skip.

The tests that matter here are the crash ones: a consumer that commits what it fetched
instead of what it processed skips a record, and a consumer that commits `offset` instead of
`offset + 1` repeats one for ever. Both are planted bugs 5 and 6, and both are caught without
any timing luck.
"""

from __future__ import annotations

import contextlib

import pytest

from tributary.broker import Broker
from tributary.consumer import Consumer, OffsetStore
from tributary.partition import Record


class SimulatedCrashError(Exception):
    """Stands in for a process dying mid-batch."""


def setup(records: list[str]) -> tuple[Broker, OffsetStore, int]:
    broker = Broker()
    broker.create_topic("orders", partitions=1)
    for value in records:
        broker.produce("orders", key="k", value=value)
    return broker, OffsetStore(), 0


def collect(seen: list[str]):  # type: ignore[no-untyped-def]
    def handler(record: Record) -> None:
        seen.append(record.value)

    return handler


def consumer(broker: Broker, offsets: OffsetStore, fetch_size: int = 10) -> Consumer:
    return Consumer(
        broker=broker,
        offsets=offsets,
        group="billing",
        topic="orders",
        partition=0,
        fetch_size=fetch_size,
    )


def test_a_consumer_processes_a_partition_in_order() -> None:
    broker, offsets, _ = setup(["a", "b", "c"])
    seen: list[str] = []

    processed = consumer(broker, offsets).run(collect(seen))

    assert seen == ["a", "b", "c"]
    assert processed == 3


def test_the_position_advances_only_after_processing() -> None:
    broker, offsets, _ = setup(["a", "b", "c"])
    c = consumer(broker, offsets)

    def fail_on_second(record: Record) -> None:
        if record.value == "b":
            raise SimulatedCrashError("died")

    with pytest.raises(SimulatedCrashError):
        c.run(fail_on_second)

    assert offsets.committed("billing", "orders", 0) == 1, "only the processed record is committed"
    assert c.position == 1


def test_a_commit_records_the_next_offset_not_the_last_one() -> None:
    """Planted bug 6: committing `offset` repeats a record for ever on every restart."""
    broker, offsets, _ = setup(["a", "b"])
    consumer(broker, offsets).run(lambda record: None)

    assert offsets.committed("billing", "orders", 0) == 2

    restarted = consumer(broker, offsets)
    assert restarted.position == 2
    assert restarted.poll() == []


def test_a_restart_resumes_without_skipping_the_unprocessed_record() -> None:
    broker, offsets, _ = setup(["a", "b", "c"])
    seen: list[str] = []

    def fail_on_b(record: Record) -> None:
        if record.value == "b":
            raise SimulatedCrashError("died")
        seen.append(record.value)

    with pytest.raises(SimulatedCrashError):
        consumer(broker, offsets).run(fail_on_b)

    consumer(broker, offsets).run(collect(seen))

    assert seen == ["a", "b", "c"]


def test_an_offset_cannot_be_committed_backwards() -> None:
    offsets = OffsetStore()
    offsets.commit("billing", "orders", 0, 5)

    with pytest.raises(ValueError, match="backwards"):
        offsets.commit("billing", "orders", 0, 4)


def test_no_record_is_skipped_at_any_crash_point() -> None:
    """The milestone's success criterion: every crash point, not one lucky one."""
    values = ["a", "b", "c", "d", "e"]

    for crash_at in range(len(values) + 1):
        broker, offsets, _ = setup(values)
        processed: list[str] = []

        def handler(
            record: Record,
            crash_at: int = crash_at,
            processed: list[str] = processed,
        ) -> None:
            if len(processed) == crash_at:
                raise SimulatedCrashError(f"crash at {crash_at}")
            processed.append(record.value)

        with contextlib.suppress(SimulatedCrashError):
            consumer(broker, offsets, fetch_size=2).run(handler)

        # Restart: a fresh consumer reading the same commit store.
        consumer(broker, offsets, fetch_size=2).run(collect(processed))

        assert processed == values, f"crash at {crash_at} lost or reordered a record"
