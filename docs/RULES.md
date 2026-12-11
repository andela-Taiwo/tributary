# Invariants

| # | Invariant | Pinned by |
|---|---|---|
| R1 | Offsets in a partition start at 0 and increase by one | `test_offsets_start_at_zero_and_increase` |
| R2 | Reading from an offset returns that record and every later one, in order | `test_reading_from_an_offset_returns_that_record_and_later_ones` |
| R3 | The same key always routes to the same partition | `test_a_key_always_routes_to_the_same_partition` |
| R4 | Records with one key keep their append order | `test_a_keys_records_stay_in_order_in_one_partition` |
| R5 | Reading past the end is empty, never an error | `test_reading_past_the_end_returns_nothing` |
| R6 | Within one group generation, a partition has exactly one owner | milestone 4 (exploration) |
| R7 | A committed offset never moves backwards | milestone 5 |
| R8 | A fetch for a partition or offset that does not exist is refused, never answered from another partition (broken: negative index, see PLAN) | milestone 2 |
| R9 | No record at or after a group's committed offset is skipped, across crashes and rebalances (at-least-once) | milestone 3 (exploration) |
| R10 | A commit from a consumer of an older generation is refused | milestone 4 |
| R11 | Offsets survive retention: a record keeps its offset, and a truncated offset reads as too old | milestone 6 |
| R12 | Without a crash or rebalance, no record is delivered twice to a group | milestone 7 |

## Rules of the codebase

- No wall clock, no sockets, no threads in `src/`; the simulator owns time and the network.
- Routing is a pure function of the key, and the round-robin state for keyless records is
  explicit rather than incidental.
- A read is a slice of an immutable list: readers cannot mutate the log.
