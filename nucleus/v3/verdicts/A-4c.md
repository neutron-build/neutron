Card: A-4c
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6 (medium)
Gate-session: Claude session b74c0004-a958-4611-a1a3-599ef3454687 (a review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3); it wrote none of the cards or commits; independent P gate, risk tier R
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 75de355f2ae1ecd7acd4ef136c378009015f7b3e
Mutants: on the scaffold c9083254 merged with de2d945a (tree cbfbfe6ea603c2fb0ea56c5f8b480cb0b00c22e3), each judged by the binaries or filters named in this gate's `mlist`, not by the whole crate; the card's: POISON-LOST-WAKEUP -> latch_mark_wakeup, deadlock at 108 | NO-MARK -> latch_mark_wakeup deadlock at 0, latch_mark_two step limit at 0 | BROADCAST-NO-MUTEX -> the same two, deadlock at 138 and 25 | BROADCAST-ONE -> latch_mark_two, deadlock at 0 | WITHDRAW-NOT -> latch_mark_wakeup and latch_mark_two, violation at 0 | WITHDRAW-DROPS-HANDED, WITHDRAW-STALE-SEQ, WITHDRAW-TAIL -> latch_withdraw_core | MARK-BEFORE-GRANT -> latch_mark_handed, violation at 0 | BATCH-OF-ONE -> latch_batch_at_once, latch_withdraw_core, latch_mark_handed (deadlock at 6) | WAIT-NO-MARK-LATCH -> poison_wait_latch and t_poison_wakeup_race_latch, deadlock at 0 and 2; also chain_stop (1) and step2_stop_race (7) | BROADCAST-SKIPS-LATCH -> the same two, deadlock at 0 and 3; also chain_stop (12) | BROADCAST-FIRST-LATCH -> the same two, deadlock at 0 and 3 | BROADCAST-BEFORE-MARK -> t_poison_wakeup_race_gate and _latch (only that filter was run) | CELL-RELEASE-DROP, CELL-RELEASE-CALL -> harness_cell_handoff, violation at 12 | G6-NO-BATCH-WAKE -> 5 passed, an equivalent as the card says | the first gate's: G-MARK-AFTER-WAKE-ONLY -> latch_mark_wakeup | G-PARK-BEFORE-MARK -> latch_mark_two | G-WITHDRAW-ONE-SEQ -> latch_withdraw_core | G-NO-AFTERCHECK-SHARED -> t_poison_before_unlatch_invariant | G-BCAST-IF-WAITING -> t_poison_wakeup_race_latch, deadlock at 657 | G-WALK-MISSES-RESERVE -> UNCAUGHT by the card's tests; own_reserve_wait, deadlock at 0 (F2) | new: S-IMAGE-REF-UNCHECKED (A-7b's new latch on the MapInner without the mark) -> UNCAUGHT by t_latch_scope_checkpoint, free_set and the eight poison_wait tests that ended within the time limit; this gate's image_ref_stop, deadlock at 0 (F2)
Followups: A-4c-F1, A-4c-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `75de355f2ae1ecd7acd4ef136c378009015f7b3e`, the replay of `5b3818bfa48ae4d799845c343439ebd3df5c8760` on `ea63d142`. The first verdict (`keep/A-4c-r1`) stands. The replay changed doc lines of `src/lib.rs` alone, and nothing that the scaffold gained since adds a wait of the pool that the stop's broadcast does not reach.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, extracted at `c9083254da67f7e534f9905a87cc4b89b7e225ec` (no `EXTRACT FAILED`), `gate` slot, `CPUWeight=10000`, `CARGO_BUILD_JOBS=4`.
- `fresh-gate: commit 75de355f2ae1ecd7acd4ef136c378009015f7b3e`; `fresh-gate: base c9083254da67f7e534f9905a87cc4b89b7e225ec`; `fresh-gate: checks passed (5273 files hashed in 6.81 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 1473 passed, 0 failed, 1 ignored. `big`: 1005.5 s wall, 374.0 s CPU, on a host at load 60 to 130.
- Literal last line: `GATE EXIT=0`. Stderr holds one line, `sh: 0: getcwd() failed: No such file or directory`.

## 1. Old against new

`git range-diff f2426f78..5b3818bf ea63d142..75de355f`: the first commit is `=`. In the second, the only hunk that differs is `src/lib.rs`'s departure lines. Read for truth: at this tip the tracker is still to come, so "no latch-scope tracker (§5.3): A-4c-B" and "which A-4c-B's tracker will check" are right, and so is the fail-stop line, which keeps only the WAL writer's errors and C-T0 v8's waits. The neighbours' words (A-5's chains, A-6b's appender) are the scaffold's own. Scope against `ea63d142`: the same 11 files, all in Touch only.

## 2. The waits of the merged tree, all of them

`git merge-tree` of `c9083254` with this tip, with A-4c-B and with A-4c-C is clean. Every condition-variable wait and yield in `crates/nucleus-store/src` of the tree with the whole chain:

| Place | What it waits for | Who ends it on a stop |
|---|---|---|
| `latch.rs:847` `latch_with` | a frame latch | this card: the mark in the predicate, the broadcast's walk |
| `latch.rs:767` `Latch::latch` | the same, no mark | no caller in `src/`; tests alone |
| `buf/gate.rs:257`, `:323` | the gate, shared and exclusive (`wait_for_flip` too) | the mark, the broadcast |
| `buf/pool.rs:1304`, `:1325` | a load's end; an unpin | the mark, the broadcast |
| `buf/cmap.rs:304` | a map latch | the mark, the broadcast |
| `buf/cmap.rs:246` | the same, diagnostics alone | no mark, as §9.2 item 3 allows a seam whose wait ends without it |
| `wal/writer.rs:556`, `:780` | room in `W_buf`; a frontier | the writer's own stop. The pool's broadcast does not reach them and the writer does not see the pool's mark: the listed departure, A-7c |
| `buf/acquire.rs:123` | the one yield; the loop asks the mark again | |

New since the first verdict, one by one:

- **A-7b.** `step2_free` waits for nothing: `map_buf` is taken by `try_lock`, the slot and free-set mutexes are leaves held across no wait, and its end goes through `after_nothing`, which broadcasts. `map_leaf` now takes the MapInner's latch once more for the last image's ref, also for a page it writes. That is a wait, in `BodyCell::take_then`, with the mark, and the broadcast's cell walk reaches it. The read of the last image's page holds nothing. Run here: `image_ref_stop` puts the map phase to sleep on exactly that latch, whose holder never lets go, and the stop ends it (1,000 executions); `step2_stop_race` stops a whole step 2 at any moment (1,000 executions).
- **A-5's chain pages.** `chain.rs` latches through `Pin::latch_shared`, one page at a time, and `read_chain`, `check` and `pages` end in `read_error`, which broadcasts on `Stopped`. The implementer's scratch test `chain_stop`, read and run again here (it passes).
- **A-6c-B.** `Appender` is a driver over the writer. It adds no wait, and no `Drop`.
- **SCALE-1.** Parsing alone: the requests, their order and what is held at each are the same in `read.rs`, `write.rs`, `pack.rs` and `plan.rs`.
- **`Drop`s.** No new one in `buf/`, `btree/` or `latch.rs`. F1's six places are the same six.

## 3. On the merged tree

The tree is `cbfbfe6ea603c2fb0ea56c5f8b480cb0b00c22e3`: `git merge-tree` of the scaffold with `de2d945a`, so this card with the two on top of it.

- **The whole of `nucleus-store` on that tree with nothing added (`cargo test --lib --tests`): 58 binaries, 624 passed, 0 failed, 0 ignored.** `latch_scope` 8, `latch_mark` 5, `buf_latch` 13, `fs_harness` 22, `fs_race` 6, `btree_chain` 4, `btree_check` 18, `free_set` 9, `big` 1.
- The first gate's own tests (`own_reserve_wait`, `own_late`, `own_strand_pool`, `own_stress`, `own_ffa_one`, `own_racer_sampled`): 6 passed. `chain_stop` and `chain_scope`: 2 passed. This gate's `image_ref_stop` and `step2_stop_race`: 1,000 executions each. `free_scope`: 4 seeds of 250.
- The mutants in the header: each one run again from the first verdict ends as it did there, those with a single killer included: `latch_batch_at_once`, `latch_withdraw_core`, `harness_cell_handoff`, `t_poison_before_unlatch_invariant` and `t_poison_wakeup_race_latch` still do their work.

## Findings

DEFECT: none that blocks. The first verdict's NITs 1 to 4 stand as written there (NIT-1: `btree/delete.rs:36` and `btree/sweep.rs:61` name A-4c where A-4c-B judges).

- NIT-5: `Pool::image_slot` (A-7b, `test-hooks` only) can mark the store without a broadcast, on a pool with no write-back or a `map_buf` that a panic poisoned. It is a diagnostic; whoever writes A-4c-F1 may take it along.
- This gate's own `image_ref_stop` failed in its first form, on the unmutated tree too ("a thread ended before U"): it waited at a frame's unlatch, and the MapLeaf it steers comes from the reserve's copy. The test was wrong, not the tree. Corrected to wait at either place, it passes 1,000 executions.

## Follow-ups

- **A-4c-F1** (src; tier R, gate P): as in the first verdict. Every mark that a `Drop` makes on a thread that is not panicking is followed by a broadcast, after the table mutex is released: `Pin::drop` on a count of 0, `FrameReservation::drop` on a failed release, `DetachOnDrop` and `FreeOnDrop` (`buf/reserve.rs`), `InFlight::drop` (`buf/imagelist.rs`), `LeafParent::drop` (`buf/cmap.rs`), each with a test that fails without it. Once this holds, a refused call need not broadcast. **Before** the first card that keeps a stopped store's handle open to other sessions (the server's, or D-5a's), and before pools of production size.
- **A-4c-F2** (tests only; tier R): the broadcast's walk reaches every frame. (a) Step 2 asleep on a reserve frame's latch (kills BROADCAST-MISSES-RESERVE; `own_reserve_wait` is a model). (b) A waiter on each ordinary frame's latch, the last included (G-WALK-SKIPS-LAST-ORDINARY). (c) A pool without write-back (G-WALK-ONLY-IN-WB). (d) At the latch, a sleeper and a request that withdraws before the broadcast. (e) **Added by this gate:** the map phase asleep on the MapInner's latch that it takes for the last image's ref (`step2.rs`, `map_leaf`). Without the mark there, S-IMAGE-REF-UNCHECKED passes what the card's lists ran on it; `image_ref_stop` in this gate's `gate_r2.rs` kills it at execution 0 and is a model. **Before A-7c**, whose checkpoint runs step 2 beside sessions.

## Not verified

- The first gate's long searches (the free-for-all's 40,000 executions a mix, the sleeper's exhaustive search), its warm-path counts and its timings were not repeated: `latch.rs` is byte for byte the one they ran on.
- The survivors ran only against the filters named in `mlist`. Acceptance lines that build were not run apart: the gate runs the whole crate, and `fs_harness`, `latch_mark` and `buf_latch` are in it. The two that only read ran on this tip: `timing words: none; departure lines: narrowed`, `scope: ok`.
Of the merged tree: no `fresh-gate.sh`, no clippy, no doc tests and no crate but `nucleus-store`; the promotion's gate does that. `free_scope` ran as 4 seeds of 250 executions, because the first run of 1,000 met this gate's own limit of 15 minutes on a loaded host. Six other runs met the same limit: `latch_scope` on the unmutated tree, judged by the whole-crate run above; G-PROBE-BEFORE-UNLATCH, run again in parts to its end; and one binary each of four mutants (C-CHAIN-HOLDS-PREVIOUS, C-CHAIN-LATCH-ESCAPES, S-IMAGE-LOAD-WAIT-UNDER-INNER, S-IMAGE-REF-UNCHECKED), whose other binaries judged them.

Evidence: `~/.cache/nv3-review/gate-A-4c-r2/` (`fresh-A.*`, `mlist`, `logs/`, `crate/`, `gate_r2.rs` in `mw/`, `nm.py`, `acc.out`).
