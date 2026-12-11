# Tributary

A Kafka-like broker: topics, partitions, offsets and consumer groups, with a fault simulator
that drops, delays and partitions the network.

> **Status: logs and routing.** Partition logs with offsets and deterministic key routing exist
> and are tested, including a property test that per-key order survives interleaving. The
> broker, consumers, groups, retention and the simulator are not built yet. See
> [the plan](docs/PLAN.md), which lists the defects found in review that come first.

```bash
make setup
make check
```
