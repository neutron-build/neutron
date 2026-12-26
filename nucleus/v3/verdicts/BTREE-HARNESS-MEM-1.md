Card: BTREE-HARNESS-MEM-1
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent, Claude session ebf117a2-613c-4151-8f01-8718bc74388f (Opus 5.6), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the tests
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: b2dc80f78f88e36013a9245a3aa30bb5ca3da563
Mutants: HOOK-HOLDS-POOL -> t_root_latch_fair_cold, t_root_latch_fair_cold_loading | READER-IO-UNDER-LATCH -> t_root_latch_fair_cold | READER-WAIT-UNDER-LATCH -> t_root_latch_fair_cold_loading | the gate's own: GATE-PRODUCT-KEEPS-FILE -> t_pin_load_race_l, t_root_latch_fair_cold, t_alloc_restart_race_loading | GATE-MARK-LOST, with READER-WAIT-UNDER-LATCH -> t_root_latch_fair_cold_loading | not rerun, red in the author's log: WALK-LAST-SLOT-SKIPPED, MAPLEAF-WAIT-UNDER-INNER, CREATE-WAIT-UNDER-MAPLEAF, RESTART-KEEPS-EMPTY-MAPLEAF
Followups: none

## Verdict in brief

The 6.1 GB came from the test support alone: the marking hook held an `Arc` of the pool it is installed in. The `Weak` ends that, the schedules are the same, and the three scenarios now fail at their first execution if anything keeps a pool.

## Gate run (test machine)

`fresh-gate.sh` run on a test machine by `vm-gate`, once. `fresh-gate: commit b2dc80f78f88e36013a9245a3aa30bb5ca3da563`, `fresh-gate: base 6f9c89405cf512cb82ac2afc5b4317a988482f43`, `fresh-gate: checks passed (5327 files hashed in 2.77 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 129 of 129 ok in 1079 s`, every step EXIT=0, `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`. In it: `nucleus-store/test/btree_harness: ok (wall 115.6 s, cpu 168.3 s, rss 23 MB)`; it was 6,150 MB before.

## 1. The product keeps no reference

- By reading: `src/` never names an `Arc` of a pool. A pool holds its file in one `Arc` field, and nothing else in `src/` takes a clone of it. The four `mem::forget` calls in `src/` are of drop guards.
- By test: `pool_ends` drops the scenario's pool and asks that its own reference to the file is the last. All 1,000 executions of each test pass. GATE-PRODUCT-KEEPS-FILE makes the pool's constructor leak one reference to the file: all three scenarios fail at execution 0, "2 hold its file".
- Its limit: it sees what keeps the pool or its file, not a lost allocation that holds neither. The level memory in the author's measurement (22 MB over the whole binary) speaks for that.
- The `Weak` can be upgraded whenever the hook runs, since a pool that is being used calls it. The mark is still made: under READER-WAIT-UNDER-LATCH two tasks stay blocked, and five if the mark is taken away.

## 2. The same schedules

I ran the author's probe (steps, and a hash of the task chosen at each) on the base's tests and on the tip's: `t_pin_load_race_l` 2,416,347 steps, `t_root_latch_fair_cold` 2,592,460, `t_root_latch_fair_cold_loading` 2,704,235, each with the same hash on both and equal to the card's. `t_alloc_restart_race_loading` I take from the author's logs, where it is the same too. No count, seed, depth or limit changes.

## 3. The two hand-written captures

They do not matter for the 8 GB machines. `ck_unit` peaked at 23 MB and `btree_space` at 17 MB in two full gates of today. The card's note says they keep their pools until the process ends; in fact both files take the hook out (`set_hook(None)`) before the test ends, so that happens only when a test fails first.
What stays large is `e4-recovery/test/workload`, 4.3 to 4.4 GB, then `bind_limits` at 1.3 GB.

## 4. With pass 275

The merge with 95d1ced4 is clean (tree 6b5ce5a990bf20f84c5c94c301262bd78a13bc61). On a test machine: clippy of nucleus-store with all targets 0; btree_harness 4, btree_floor 2, btree_space 28, ck_unit 27, latch_scope 8 passed, 0 failed.

## 5. Scope

Two test files, both in Touch only.

NIT: the card's note on `btree_space.rs` and `ck_unit.rs`, as above. NIT: `HEAVY` in `tools/run_tests.py` can lose `btree_harness`; until then it only waits for `workload`.

## Not run

The four mutants named in the header; the fourth test's schedule probe; the merge with the other cards of pass 276; Miri, the sanitizers, macOS; the Acceptance lines through `run_card`.
