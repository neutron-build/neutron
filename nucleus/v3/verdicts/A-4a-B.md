Card: A-4a-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (medium)
Gate-session: claude-code session (T3 Code review sub-agent, the confirming P gate for A-4a-B after REWORK 1, tier R, effort medium; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, the GLM 5.4 runner attempts, the rework, nor the first verdict, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: b89cc09a4a86c898f069f5dbbf8e594450e9e1b7
Mutants: R1 re-gate, each on a fresh extract, whole `--test btree_create` binary under an outer timeout of 150 s: C05-ALLOC-RETRY-LOWEST -> create_restart_bound (+3 more), G01-RESTART-DROPS-NEW-PIN -> create_restart_bound, restart_drops_emptied_mapleaf, S-A04-ALLOC-NO-HELD -> create_keeps_the_mapleaf_pins_from_taken, restart_drops_emptied_mapleaf, S-D03-RESTART-CAUSE-ALWAYS-NEED -> restart_drops_emptied_mapleaf, restart_drops_emptied_pin_before_pinning_another: all FAIL rc=101 in 1-2 s, none hangs | F1 spot-checks (12, covering (a)-(h)): G05, G06 -> height_bound_admits_a_tree_of_h_levels; S-A06 -> create_keeps_the_mapleaf_pins_from_taken; N01 -> restart_drops_emptied_pin_before_pinning_another; S-R14 -> read_rejects_unmapped_child; S-R15 -> read_broadcasts_after_releasing; S-C05 -> check_rejects_leaves_at_two_depths; S-C07 -> check_rejects_overlapping_cells; S-B02 -> height_bound_seams; S-O07, S-A01 -> create_restarts_for_no_frame; G04 -> reader_keeps_its_cold_pin | C20 re-anchored (C20r, h_min -> H_MIN inside the build fix's closure) -> test_h_min_knob | own: O1-RESTARTPINNED-FIRST -> create_makes_empty_leaf_root, create_restarts_for_no_frame, but restart_drops_emptied_mapleaf HANGS (A-4a-B-F3); O2-RESTART-EVENT-AFTER-PIN UNCAUGHT (hook placement only, NIT)
Followups: A-4a-B-F2, A-4a-B-F3

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `b89cc09a4a86c898f069f5dbbf8e594450e9e1b7`, rebased onto scaffold `d44fdff1`.

Every item of the first verdict (REWORK at f74c26a1, formerly 310d4f16) is closed:
- **The build fix** (52122809) touches only `with_writeback_at_floor_for_tests`, which is `#[cfg(feature = "test-hooks")]` and one of Work 2's three items. It leaves A-3c-C's lines alone: `git diff d44fdff1 b89cc09a -- src/` has 0 removed lines.
- **R1** (ebb75877). `restart_drops_emptied_mapleaf` now records, releases, joins and only then asserts, and `Steer::spawn` sends `Done` through a `DoneOnDrop`. The four re-gate mutants each fail the whole `--test btree_create` binary in 1–2 s, with rc 101.
- **A-4a-B-F1, items (a)–(h):** 12 spot-check mutants, covering all eight items, are caught on fresh extracts at the tests the implementer names. Test (g) is deterministic under load.

The rework's changes to `src/btree/` are comments only. No engine line moved after the first gate's review, so that review's rulings 1–3 on the engine stand.

One residual is filed as a follow-up and does not block the merge (A-4a-B-F3). When T1's events come in an order the script does not expect, the script can still block in `next_event` while T1 is paused at a later armed point. My hook-placement mutant O1 hangs the test this way. No engine-logic mutant I could find reaches that path.

## The gate run

The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through the shallow `--no-local` clone, scaffold `d44fdff1ec1a226e4f9e7b4097eae33b7f986485`. The run used `systemd-run --user --scope --quiet -p CPUWeight=10000 --` with TMPDIR under /var/tmp. Host load was 21–48 throughout (16 CPUs), because the gate ran alongside the mutant runs.

```
fresh-gate: commit b89cc09a4a86c898f069f5dbbf8e594450e9e1b7
fresh-gate: base d44fdff1ec1a226e4f9e7b4097eae33b7f986485
fresh-gate: checks passed (5105 files hashed in 5.02 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
STEP api-surface EXIT=0
GATE EXIT=0
```

The literal last line of the script is `GATE EXIT=0`, and the wrapper rc is 0. No known load row (FAST-TRACK §3, ENF-TIMING-1) appeared. There was no zombie row, no SIGTERM and no E1C-FLAKE-1 or SIMENV-FLAKE-1 failure, so no step was re-run. The enforcement step was skipped because no `scripts/` or `tools/` path changed.

Acceptance lines 8 and 9 were checked on the worktree tip, with a clean status:
- both greps are empty;
- the merge base is `d44fdff1`, and every changed path is on Touch only;
- `src/btree/` holds exactly its five files;
- the seed's `tree.rs` and `pool.rs` are still present;
- the one `allow` is still `btree_support/mod.rs:1`.

## The build fix

52122809 rewrites only the body of `with_writeback_at_floor_for_tests` in `wb.rs`. It computes A-3c-C's `Sums` in `sums()`'s order, with `h_min` in place of `H_MIN`, and then destructures `Built`, which is exactly what `with_writeback` does. A-3c-C's `sums` hard-codes `H_MIN`, so computing the sums locally is the only way to pass a different floor without editing A-3c-C's code.

Every line of the card's diff under `src/buf/` against the scaffold is an addition. The function and the field are both `test-hooks` only (Limit 2).

## R1

**The fix.** `script()` returns a `Record` of the events it received, the controller's three `create`s and A's frame counts. It stops at the first `is_end()` event. The scope then calls `release_all`, joins T1 and returns, and every assertion follows the scope.

**Evidence.** Each mutant ran on its own fresh `git archive` extract, using a copy of the pristine target with nucleus-store's artifacts deleted. Each ran the whole binary under an outer timeout of 150 s:

| mutant | result | tests that failed |
|---|---|---|
| C05-ALLOC-RETRY-LOWEST | FAIL rc=101, 1 s | create_restart_bound, restart_drops_emptied_mapleaf, restart_drops_emptied_pin_before_pinning_another, create_keeps_the_mapleaf_pins_from_taken |
| G01-RESTART-DROPS-NEW-PIN | FAIL rc=101, 1 s | create_restart_bound, restart_drops_emptied_mapleaf, restart_drops_emptied_pin_before_pinning_another |
| S-A04-ALLOC-NO-HELD | FAIL rc=101, 2 s | create_keeps_the_mapleaf_pins_from_taken, restart_drops_emptied_pin_before_pinning_another, restart_drops_emptied_mapleaf, create_restart_bound |
| S-D03-RESTART-CAUSE-ALWAYS-NEED | FAIL rc=101, 2 s | restart_drops_emptied_pin_before_pinning_another, restart_drops_emptied_mapleaf |

**Other threaded tests.** I checked every other `thread::scope` in the three binaries: `btree_create.rs` at 499 and 938, and `btree_read.rs` at 265, 309 and 762. None asserts or expects inside its scope. Each one releases all its pauses and joins before it asserts. `create_restarts_for_no_frame` (938) loops on `next_event` and breaks on any event other than an `UnpinWait`. It gives back the pins it holds before it joins.

**Residual (A-4a-B-F3).** The script takes four events in a fixed order, but it releases "alloc" only after event 2 and "pinned" only after event 4. Suppose T1 reaches an armed pause one step earlier than the script expects, for example `Arrived("pinned")` arriving as event 3. The script then waits for event 4, and T1, paused, can never send it.

My mutant **O1-RESTARTPINNED-FIRST** fires `RestartPinned` before the restart's `Restart` event, in `op.rs` `restart`. The binary records `create_makes_empty_leaf_root` and `create_restarts_for_no_frame` as FAILED, and then `restart_drops_emptied_mapleaf has been running for over 60 seconds`, ending at rc 124. The mutant is detected, but the card-form kill hangs.

Every reachable path to this hang that I found needs a change to where the hook fires, not to the engine's logic. Each restart follows a `BeforeAlloc` and fires `Restart` before `RestartPinned`. The NoFrame restart needs a pool with no free frame, which this fixture does not build. So this is not a REWORK cause. The fix is small: when `script` receives an `Arrived(tag)` that it did not expect at that step, it should record the event, release every pause and stop.

## F1 kills

I re-ran 12 of the implementer's claimed kills on fresh extracts, under the same harness, using the first gate's own mutant definitions (`gate-A-4a-B/r2/mutants.py`). Each fails at the claimed test, with rc 101:

| item | mutant | caught by |
|---|---|---|
| (a) | G05-READER-START-DEPTH-2 | height_bound_admits_a_tree_of_h_levels |
| (a) | G06-CHECK-DEPTH-GE | height_bound_admits_a_tree_of_h_levels |
| (b) | S-A06-A2-DROPS-TAKEN-HELD | create_keeps_the_mapleaf_pins_from_taken |
| (c) | N01-EMPTIED-DROPPED-AFTER-NEW-PIN | restart_drops_emptied_pin_before_pinning_another |
| (d) | S-R14-PIN-UNMAPPED-INTERNAL | read_rejects_unmapped_child |
| (d) | S-R15-READ-ERROR-NO-BROADCAST | read_broadcasts_after_releasing |
| (e) | S-C05-LEAF-DEPTH-OFF | check_rejects_leaves_at_two_depths |
| (e) | S-C07-OVERLAP-OFF | check_rejects_overlapping_cells |
| (f) | S-B02-LOWER-REFUSES-H | height_bound_seams |
| (g) | S-O07-NOFRAME-RESERVE-GATED-LIE | create_restarts_for_no_frame |
| (g) | S-A01-ALWAYS-TRY-RESERVE | create_restarts_for_no_frame, restart_drops_emptied_pin_before_pinning_another |
| (h) | G04-READER-COLD-PIN-DROPPED | reader_keeps_its_cold_pin |

**C20.** I re-anchored card row 20 as the implementer noted: `h_min` becomes `super::sizing::H_MIN` inside the build fix's closure, a change of indentation only. It is caught by `test_h_min_knob`.

**The other claimed kills.** The implementer's full table, `impl-A-4a-B-rw1/results/g-summary.txt`, shows 124 runs: 100 FAIL, 2 HANG (S-A10 and S-A22, both inherent, as the first gate ruled) and 21 UNCAUGHT. The 21 survivors are the first gate's equivalent, unreachable or later-card set, plus G02 and G03.

**S-O06.** It is caught by (c)'s `restart_drops_emptied_pin_before_pinning_another`, not by (g)'s test. The rework's message says so, and that is acceptable.

**(g) determinism.** The test passed 1,800 of 1,800 runs alone (12 parallel loops × 150) and 300 of 300 runs of the whole `btree_create` binary (6 parallel loops × 50). Load was 43–48 at the time, alongside the gate run, with no failure. The fix in b89cc09a makes the test deterministic by design. The controller gives back exactly one pin, an LPID page's, at T1's first unpin wait, so T1's reserve can take only that frame and every MapLeaf stays resident. A second wait releases everything, so no wait can outlive the script.

## Work 0(a): cleared

The rebase takes S-STORE from 7.25 to 7.27. I diffed §5.2, §5.4, §5.6 and §9.2 word by word between `ab44e2f9` and `d44fdff1`. No other subsection that Work 0(a) names changed.
- **§5.2:** S-OMICRON's dirty victim written with no record. This is eviction and write-back, which belong to A-3c, not this card.
- **§5.4:** the 53200 rule now excepts a GC sweep step and a drop-walk step, whose job skips the tree. This card builds neither: a client read's 53200 still returns without the mark. The new `t_height_bound` (c) lowers the bound and then raises it again "as an open with the larger pool sets it". The card's seam takes any `1..=sizing.height` (F1 (f), S-B02 now killed), so raising back to the pool's own height is supported. The new fixture paragraph about the S1 flip belongs to A-4a-E's variant.
- **§5.6:** the claim keeps the copy findable until its record is appended. That is A-3c and A-7a work.
- **§9.2:** "A restart is no failure". The card's restart is an outcome: `Op::restart` returns `Progress::Retry`, and `alloc.rs:261` turns a `Restart` from `try_reserve_with` into the NoFrame restart. `fail_stop` makes no mark for `StoreError::Restart` (poison.rs:261, which predates this card). §9.2 also adds "a tree too tall for a background step" (not built here) and a test-seam rule for waits on a marked store (not used here).

No rule this card builds changes, so the STOP condition is cleared.

## The implementer's note for P: `PoolStats.reserved` at rest

With A-3c-C merged, a pool with write-back state sets its last `R_EPOCH` frames apart as the epoch-copy reserve (`Pool::build`, BUF-RESERVE-APART), and `stats().reserved` counts them. This matches the spec. R-1-memory §4.3 and its table place the reserve's frames "inside `F`", owned for the claim (S-STORE §5.6), and `PoolStats.reserved` is documented as "frames owned by a reservation". A write-back pool therefore never reports 0 at rest, and should not.

It does not affect this card:
- No line in `src/btree/` reads `stats()`.
- The tests that count reservations take `base = stats().reserved` before the operation and assert deltas: `restart_drops_emptied_pin_before_pinning_another` (line 770) and `create_restarts_for_no_frame` at 903.
- `create_restarts_for_no_frame` asserts `reserved == reserve_frames().len()` before the operation.

## Notes

- NIT: **O2-RESTART-EVENT-AFTER-PIN**, which fires the allocation restart's `Restart` after it drops the emptied pin and pins the next MapLeaf, survives. The event's placement relative to the drop and the pin is not pinned by any test. It is a hook position, never a production decision.
- NIT: the first gate's NITs on double `read_error` and the `FirstMutation` timing still apply. The rework did not touch that code.

## Follow-ups

**A-4a-B-F2** is carried over unchanged from the first verdict. It goes to A-4a-C: a deterministic kill for READER-PARENT-EARLY-RELEASE (G03), using a reader-against-split race on A-4a-C's own code.

**A-4a-B-F3** (test-only, tier R; it can fold into A-4a-C, A-4a-E or any card that next touches `btree_create.rs`). Make `restart_drops_emptied_mapleaf`'s `script` safe against T1 reaching an armed pause before the step that releases it:
- When `Record::next` receives an `Arrived(tag)` that the current step does not expect, it records the event, calls `release_all` and stops, just as it already stops on `is_end()`.
- Alternatively, arm "pinned" only after "alloc" is released, and treat an early `Arrived` as an end.

The kill to use is the gate's O1-RESTARTPINNED-FIRST (in `op.rs` `restart`, fire `RestartPinned` before the `match`, not after it): the whole `--test btree_create` binary must exit non-zero instead of hanging. The same check applies to any later threaded test that arms two or more pauses.
