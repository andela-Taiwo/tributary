# Invariants

| # | Invariant | Pinned by |
|---|---|---|
| R1 | Offsets in a partition start at 0 and increase by one | `test_offsets_start_at_zero_and_increase` |
| R2 | Reading from an offset returns that record and every later one, in order | `test_reading_from_an_offset_returns_that_record_and_later_ones` |
| R3 | The same key always routes to the same partition | `test_a_key_always_routes_to_the_same_partition` |
| R4 | Records with one key keep their append order | `test_a_keys_records_stay_in_order_in_one_partition` |
| R5 | Reading at the end is empty; reading beyond it is refused | `test_reading_at_the_end_returns_nothing`, `test_reading_beyond_the_end_is_refused` |
| R6 | Within one group generation, a partition has exactly one owner | milestone 4 (exploration) |
| R7 | A committed offset never moves backwards | `test_an_offset_cannot_be_committed_backwards` |
| R8 | A fetch for a partition or offset that does not exist is refused, never answered from another partition | `test_a_partition_that_does_not_exist_is_refused_and_never_reads_another`, `test_fetching_beyond_the_end_is_an_error_not_an_empty_list` |
| R9 | No record at or after a group's committed offset is skipped, across crashes and rebalances (at-least-once) | crashes: `test_no_record_is_skipped_at_any_crash_point`, `test_a_crash_between_processing_and_committing_repeats_only_that_record`; rebalances: milestone 4 |
| R10 | A commit from a consumer of an older generation is refused | milestone 4 |
| R11 | Offsets survive retention: a record keeps its offset, and a truncated offset reads as too old | `test_offsets_survive_truncation_of_the_start_of_the_log`, `test_reading_an_offset_before_the_start_is_too_old_not_empty` |
| R12 | Without a crash or rebalance, no record is delivered twice to a group | milestone 7 |

## Rules of the codebase

- No wall clock, no sockets, no threads in `src/`; the simulator owns time and the network.
- Routing is a pure function of the key, and the round-robin state for keyless records is
  explicit rather than incidental.
- A read is a slice of an immutable list: readers cannot mutate the log.
