# 0001: Delivery is checked by exploration and an independent checker

## Status

Accepted

## Context

The broker's guarantees (no skipped records, one owner per partition, per-key order) fail
only under particular orderings of fetches, commits, rebalances, crashes and retention.
Example tests cover only the orderings someone wrote down. Running a real Kafka cluster as a
reference would need a JVM and real time, and would compare against a different protocol.

## Decision

- Broker, consumer and group logic stay pure functions of state and message, with the clock
  and the network injected, so a scheduler can choose every step.
- Small scenarios are explored exhaustively over the real code; every rule in RULES.md is
  checked in every state, and the first violation is a shortest, replayable trace.
- An independent checker re-derives the guarantees from produce, delivery and commit logs
  alone and never imports the broker.
- Larger runs use seeded fault simulation, reported separately.
- Every rule has a planted bug that one of these must catch.

## Consequences

- The delivery guarantee is written down once (at-least-once, one owner per generation) and
  every rule is consistent with it.
- Claims carry their bounds: scenario, state count, seeds.
