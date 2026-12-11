# Plan: event-stream

## Core slice

A broker that stores records in partitioned, ordered logs, that clients can produce to and
consume from, and that tracks consumer-group offsets so a group of consumers splits the
partitions of a topic without duplicating work.

## Milestones

- [x] **0. Partition logs.** Append with offsets, read from an offset, per-partition order.
- [x] **1. Topic routing.** A key always maps to the same partition (hash), no key rotates
      round-robin; per-key order under interleaved appends is a property test. 13 tests.
- [ ] **2. Broker.** Topics, produce and fetch over an in-process API; offsets validated.
- [ ] **3. Consumer.** Poll from an offset, track position, at-least-once delivery.
- [ ] **4. Consumer groups.** Join/leave, partition assignment, rebalance; a rebalance must
      not deliver a record twice to the same group.
- [ ] **5. Offset management.** Committed offsets per group/partition; a crash resumes from
      the last commit, so records may repeat but never skip.
- [ ] **6. Retention.** Time and size based truncation; a truncated offset reads as "too
      old", not as empty.
- [ ] **7. Fault simulator.** In-process network with latency, drops and partitions; slow
      consumers; broker restart.
- [ ] **8. Admin CLI and dashboard.** Create topics, describe groups, watch lag.

## Invariants (see RULES.md)

Per-key order, exactly-one-owner per partition in a group, and offsets that never go
backwards for a committed group.

## Non-goals

- Replication and ISR (stretch), compaction (stretch), exactly-once (stretch).
- Real sockets: the transport is in-process, so tests are deterministic.
- Throughput claims.
