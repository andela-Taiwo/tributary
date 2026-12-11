# Plan: Tributary

## Core slice

A broker that stores records in partitioned, ordered logs, that clients can produce to and
consume from, and that tracks consumer-group offsets so a group of consumers splits the
partitions of a topic without losing records, and with duplicates only where the delivery
guarantee allows them.

## Delivery guarantee (stated once, used everywhere)

Tributary is **at-least-once**: after any crash, rebalance or retry, every record at or after
a group's committed offset is delivered again, so a record may be seen twice but is never
skipped. Within one group *generation*, a partition has exactly one owner, so no two live
consumers receive the same partition at the same time. Exactly-once is a stretch goal and is
not promised.

## How correctness is proven

A broker's bugs live in the timing between a fetch, a commit and a rebalance: a consumer
commits an offset for records it has not processed, a rebalance hands a partition to a new
owner while the old one is still fetching, retention deletes the record a slow consumer was
about to read. Example tests only cover the timings someone thought of. So the rules in
[RULES.md](RULES.md) are checked three independent ways:

- **Exhaustive exploration (the referee for small cases).** One topic with two partitions, a
  group of up to three consumers, a handful of records: every reachable state is explored
  breadth first, where a step is one produce, one fetch, one commit, one join or leave, one
  crash or restart, one retention pass, or one message delayed or dropped. Every rule is
  checked in every state; a broken rule comes back as the shortest replayable trace. The
  exploration drives the real broker code, not a model of it.
- **An independent delivery checker** reads only the produce log and each consumer's
  delivery and commit log, and re-derives the guarantees (nothing skipped, per-key order,
  one owner per partition per generation, committed offsets never moving backwards) without
  importing the broker.
- **Seeded fault simulation** for larger runs: many partitions and consumers, thousands of
  records, latency, drops, slow consumers and broker restarts, replayable from the seed.
- **Planted bugs (canaries)** that exploration, the checker or simulation must catch, each
  kept as a test.

Claims are stated with their bounds: "zero violations in all N reachable states of this
scenario", "zero checker violations in M seeded runs", never "correct".

## The numbers

- **Exploration:** zero violations of R1 to R12 in every reachable state of the standard
  scenarios (single consumer with a crash, a group of three with joins and leaves, retention
  racing a slow consumer), states counted.
- **Simulation:** zero checker violations in 1,000 seeded runs with 8 partitions, 5
  consumers and broker restarts.
- **Duplicates, measured:** the number of redelivered records per run is reported, and is
  zero in runs with no crash or rebalance.
- **Teeth:** at least 12 planted bugs, each caught with its shortest trace:
  1. a key's partition chosen with Python's salted `hash()`, so routing changes per process;
  2. a negative partition index wrapping round to the last partition;
  3. offsets renumbered from zero after retention truncates the start of a log;
  4. a truncated offset read as empty instead of "too old";
  5. a consumer committing the offset of the last record fetched rather than processed;
  6. a commit storing `offset` instead of `offset + 1`, so a restart repeats one record for
     ever or skips one;
  7. a committed offset allowed to move backwards;
  8. a rebalance assigning one partition to two consumers in the same generation;
  9. a commit from a consumer of an old generation accepted after a rebalance;
  10. a partition left with no owner after a consumer leaves;
  11. a fetch from a deleted or never-created partition returning another partition's data;
  12. keyless round-robin state shared across topics.

## Known defects found in review (fix first)

Reproduced by running the code:

- **A negative partition index reads another partition.** `Topic.read_from(-1, 0)` returns
  the records of the last partition, because Python lists accept negative indexes. A fetch
  for a partition that does not exist must be refused (planted bug 2).
- **A key that is not valid UTF-8 crashes routing.** A string holding a lone surrogate (for
  example `"\ud800"`) raises `UnicodeEncodeError` in `partition_for`. Keys must either be
  validated at produce time with a clear error, or treated as bytes throughout.
- **R8 contradicted the delivery guarantee.** It said a rebalance delivers each record "at
  most once" per group, which is impossible together with at-least-once delivery after a
  crash. It is replaced by one owner per partition per generation (R6) and no skipped records
  (R9).
- **Offsets are list positions.** `next_offset` is `len(records)`, which breaks as soon as
  retention removes the start of the log. Milestone 6 needs a stored base offset; the change
  belongs in the partition before anything depends on it.

## Milestones

Each milestone has a success test, and none starts until the one before passes it.

- [x] **0. Partition logs.** Append with offsets, read from an offset, per-partition order.
- [x] **1. Topic routing.** A key always maps to the same partition (stable hash), keyless
      records rotate round-robin; per-key order under interleaved appends is a property
      test. (Has the first two defects above.)
- [ ] **2. Fixes and the broker.** The review defects fixed test-first; topics created and
      described; produce and fetch over an in-process API; partition and offset validated
      with distinct errors. *Success:* bugs 1, 2 and 11 caught.
- [ ] **3. Consumer.** Poll from a position, process, commit; at-least-once after a crash.
      *Success:* no record skipped in every explored crash point; bugs 5 and 6 caught.
- [ ] **4. Consumer groups.** Join, leave, heartbeats on the virtual clock, generations,
      partition assignment (range and round-robin), rebalance. *Success:* R6 holds in every
      reachable state of the three-consumer scenario; bugs 8, 9 and 10 caught.
- [ ] **5. Offset management.** Committed offsets per group and partition, durable across a
      broker restart, never moving backwards. *Success:* bug 7 caught.
- [ ] **6. Retention.** Time and size based truncation with a base offset; a truncated offset
      reads as "too old", and a group's reset policy (earliest or latest) decides what
      happens. *Success:* bugs 3 and 4 caught.
- [ ] **7. Independent checker and fault simulator.** The delivery checker that imports
      nothing from the broker; seeded runs with latency, drops, slow consumers and restarts.
      *Success:* the checker agrees with exploration on every explored state, catches every
      planted bug, and 1,000 seeded runs are clean; bug 12 caught.
- [ ] **8. Admin CLI.** Create and describe topics, describe groups with lag per partition,
      `explore SCENARIO` printing the state count or the shortest trace.

## Invariants (see RULES.md)

Every one is pinned by a test, checked in every explored state where it concerns timing, and
guarded by a canary that breaks the code and shows the test failing.

## Non-goals

- Replication and in-sync replicas (stretch), compaction (stretch), exactly-once (stretch).
- Real sockets or Kafka wire compatibility: the transport is in-process, so tests are
  deterministic.
- Throughput claims beyond the stated simulation budget.
