Card: SPEED-1
Class: core
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-SPEED-1-gate (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3, whose orchestrator wrote the card and the change; this session wrote neither)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 0d2090ec6e0d62de28a7fc27329ac3549773c6ca
Mutants: STAMP-HOP-UNSTAMPED -> wal_race (4 tests) + wal_stamps_name_durable_end, SEAL-STALE-HEAD -> wal_race (6 or more) + wal_sync_covers_earlier_boots + wal_writer_errors, G-UNCLAIM-ALWAYS -> a_dropping_name + two_drops, FENCE-REREAD -> 3 of sweep_beside + sweeps_beside_a_merger_and_a_writer, COUPLING-OFF -> concurrent_writers_and_readers + btree_race, CHARGE-TORN -> threads_share_an_account_and_never_pass_its_cap, CREDIT-TORN -> threads_share_an_account_and_never_pass_its_cap, RECURSE-DRIVER -> pipeline (stack overflow), OPERATOR-DEPTH-OFF -> t_bind_limits + t_stack_shapes
Followups: none

## Gate run
fresh-gate.sh run on a test machine by vm-gate, against base 3b3a14f75ab8a58708d3afa950c3009a03ac407b: every step EXIT=0, enforcement-tests included, GATE EXIT=0, vm-rc=0. The change is one file, nucleus/v3/Cargo.toml.

## 1. The checks are on
- Cargo's unit graph for `cargo test --workspace` at this commit: every library and test, dependencies too, has debug assertions and overflow checks on. nucleus-sql is at opt-level 0, its tests and doctest included; the other workspace crates are at 1.
- Live, on a copy: a function added to the library of each of the seven crates, called from a test. In each, `x + 1` on 255 and a false `debug_assert!` both panic, and an overflow in the test's own code does too.

## 2. No test I tried sees less
Nine mutants, each built and run on one machine with the base's profile and with this one. The outcome is the same at both levels, test by test (of a binary's failing tests the first six by name were compared).
- **Harness:** STAMP-HOP-UNSTAMPED, SEAL-STALE-HEAD, G-UNCLAIM-ALWAYS, and FENCE-REREAD in sweep_race.
- **Real threads, run again and again:** COUPLING-OFF (a writer releases the parents of an unsafe child) is red 10 of 10 times at each level, in `concurrent` and in `btree_race`. CHARGE-TORN and CREDIT-TORN (an account's read-modify-write split in two) are red 20 of 20 at each.
- **Stack:** RECURSE-DRIVER, the pipeline's loop as a call to itself in tail position, still overflows the 128 KiB stack; opt-level 1 did not turn it back into a loop. OPERATOR-DEPTH-OFF is caught in bind_limits at both levels, and missed by `parse` at both. nucleus-sql's own frames do not change, since it stays at 0.
- **Schedules:** what harness_selftest, timed_wait and wal_race print of seeds, executions and shares is the same at both levels, all 2,810 lines. They took 57 s before and 7 s now.
- **Time limits:** I tried no mutant of a time limit. By reading, the parser's 10 s watchdog is in nucleus-sql, unchanged; the store's limits are upper bounds on a wait, which faster code does not weaken.

## 3. Nothing depends on the dev profile
By reading: no file under nucleus/v3/scripts or tools reads or sets it. gate.sh's relbuild uses release and refuses any level but 3. The enforcement suite fakes cargo's output for its profile rows. nbench tells a debug build by `debug_assertions`, which stay on, so it still refuses to measure with one. The wasm32 step now builds at opt-level 1 too.

NIT: `CARGO_PROFILE_DEV_OPT_LEVEL`, which some of our mutant scripts set, no longer reaches nucleus-sql: its package entry should win. By cargo's rules, not run.

## Not run
The laptop's gate (promote-pass runs it); a comparison of all tests under mutants; the card's timings, except as above.
