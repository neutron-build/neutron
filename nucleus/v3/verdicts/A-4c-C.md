Card: A-4c-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude session b74c0004-a958-4611-a1a3-599ef3454687 (a review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3); it wrote none of the cards or commits; independent P gate, risk tier R
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: de2d945a3f6c80ba1d73b81a758f4a7d86edad34
Mutants: on the scaffold c9083254 merged with de2d945a (tree cbfbfe6ea603c2fb0ea56c5f8b480cb0b00c22e3), each judged by the binaries or filters named in this gate's `mlist`, not by the whole crate; the card's, each at execution 0: MAP-PARENT-UNDER-CHILD, MAP-DROP-BEFORE-REF, MAP-REF-SET-STALE -> t_latch_scope_map | CKPT-WAIT-HOLDING-MAP -> t_latch_scope_checkpoint | POOL-FLOOR-BLOCK -> t_latch_scope_floor | POISON-AFTER-UNLATCH -> t_poison_before_unlatch_reader | new: S-IMAGE-LOAD-WAIT-UNDER-INNER (a load waited for under the MapInner's latch, in A-7b's code) -> t_latch_scope_checkpoint, deadlock at 0, and t_latch_scope_map, at 8
Followups: A-4c-C-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `de2d945a3f6c80ba1d73b81a758f4a7d86edad34`, the replay of `cd7404e2bedcff965bb4da774fc3a8fafa5fb973`. The card's commit is the same patch, line for line. Its four tests pass on the tree merged with the scaffold, over A-7b's new step 2, and its six mutants still die at execution 0.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, extracted at `c9083254da67f7e534f9905a87cc4b89b7e225ec`, `gate` slot, `CPUWeight=10000`, `CARGO_BUILD_JOBS=4`.
- `fresh-gate: commit de2d945a3f6c80ba1d73b81a758f4a7d86edad34`; `fresh-gate: base c9083254da67f7e534f9905a87cc4b89b7e225ec`; `fresh-gate: checks passed (5275 files hashed in 9.02 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 1481 passed, 0 failed, 1 ignored; `latch_scope` 232.2 s wall, 851.1 s CPU.
- Literal last line: `GATE EXIT=0`. Stderr holds one line, `sh: 0: getcwd() failed: No such file or directory`.

## 1. Old against new

`git range-diff`: the card's own commit is `=`. Scope against `9fed93fb`: `tests/latch_scope.rs` alone.

## 2. What the scaffold gained, against these tests

- **A-7b changed the code three of them run.** The map phase takes the MapInner's latch once more for each MapLeaf it writes, and reads the last image's page holding nothing. The map and checkpoint variants run that code up to `step2_map`, for a first image: there is no last image yet, so they never reach the read. `step2_free` is in neither. This gate's `free_scope` does both under the tracker (below); a lasting form belongs to A-4c-C-F1's fixture.
- **SCALE-1** changed the parse in the floor variant's and the reader form's descents, not a latch. **A-5** and **A-6c-B** are in none of the four.
- The oracles still judge what they did: `check_image` reads image 1 back, and A-7b left the map phase's home rules as they were.

## 3. On the merged tree

The tree is `cbfbfe6ea603c2fb0ea56c5f8b480cb0b00c22e3`: `git merge-tree` of the scaffold with `de2d945a`.

- **The whole of `nucleus-store` on that tree with nothing added (`cargo test --lib --tests`): 58 binaries, 624 passed, 0 failed, 0 ignored.** `latch_scope` 8, `latch_mark` 5, `buf_latch` 13, `fs_harness` 22, `fs_race` 6, `btree_chain` 4, `btree_check` 18, `free_set` 9, `big` 1.
- This gate's `free_scope`: two whole step 2s, each with `step2_free`, under the tracker, 4 seeds of 250 executions: no report.
- The mutants in the header: the six of the card die at execution 0, in the tests that the first verdict names.

## Findings

DEFECT: none that blocks.

## Follow-ups

- **A-4c-C-F1** (tier P, tests only; **before A-7d**, which runs the copy path in full): give the map variant two writers that reach the reserve through the product's `write_guard` under a MapLeaf's latch; §15.1 lists S3 until then. **Added by this gate:** let the same fixture run a second checkpoint with `step2_free` at the end of each, so that A-7b's read of the last image's page and the free set's phase run under the tracker (`free_scope` in this gate's `gate_r2.rs` is a model).
- **A-4c-C-F2** is closed: S-STORE has all three sentences (I-LATCH's place of LOAD-ACROSS-YIELD, §15.1's rows `t_latch_scope` and `t_poison_before_unlatch`), read here at draft 7.33.

## Not run

The second seeds and the full shares of the first verdict: the tests are the same bytes. Acceptance lines that build were not run apart; the ones that only read ran on this tip: `timing words: none`, `scope: ok`. An exhaustive search.
Of the merged tree: no `fresh-gate.sh`, no clippy, no doc tests and no crate but `nucleus-store`; the promotion's gate does that. `free_scope` ran as 4 seeds of 250 executions, because the first run of 1,000 met this gate's own limit of 15 minutes on a loaded host. Six other runs met the same limit: `latch_scope` on the unmutated tree, judged by the whole-crate run above; G-PROBE-BEFORE-UNLATCH, run again in parts to its end; and one binary each of four mutants (C-CHAIN-HOLDS-PREVIOUS, C-CHAIN-LATCH-ESCAPES, S-IMAGE-LOAD-WAIT-UNDER-INNER, S-IMAGE-REF-UNCHECKED), whose other binaries judged them.

Evidence: `~/.cache/nv3-review/gate-A-4c-r2/` (`fresh-C.*`, `mlist`, `logs/`, `crate/`, `gate_r2.rs` in `mw/`, `acc.out`).
