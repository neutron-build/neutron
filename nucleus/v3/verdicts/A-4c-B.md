Card: A-4c-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude session b74c0004-a958-4611-a1a3-599ef3454687 (a review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3); it wrote none of the cards or commits; independent P gate, risk tier R
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 9fed93fb80e368b337a8491d12ee3c6d358531d9
Mutants: on the scaffold c9083254 merged with de2d945a (tree cbfbfe6ea603c2fb0ea56c5f8b480cb0b00c22e3), each judged by the binaries or filters named in this gate's `mlist`, not by the whole crate; the card's: LATCH-ACROSS-YIELD, NESTED-READ-UNDER-LATCH -> t_latch_scope_two_leaves at 0 | LOAD-ACROSS-YIELD -> t_latch_scope_load at 0 | COUPLING-EARLY-RELEASE -> row_i_latch_writers (T-COUPLING) at 0 | PACK-RIGHT-FIRST, DELETE-LEFT-FIRST, FINISH-HOLD-DEEPER -> row_i_latch_paths, order | the first gate's: G07-MAPLEAFS-DESCENDING -> row_i_latch_paths, order | G08-TREE-UNDER-MAPLEAF -> row_i_latch_writers, order at 0 | G09-UPWARD -> t_latch_scope_floor, order at 0 | G10-RECURSIVE -> row_i_latch_writers, deadlock at 0 | G12-PIN-ESCAPES -> t_latch_scope_two_leaves at 0 | G14-GATE-UNDER-LATCH -> t_latch_scope_floor, deadlock at 0 | G19-STEP2-YIELDS -> t_latch_scope_map, yield at 0 | G16-READER-NO-COUPLING -> btree_spec reader_holds_its_parent_against_a_split | left to this card by A-4c's NIT-3: G-LEAFPARENT-SILENT -> row_i_latch_paths, t_latch_scope_map, _floor and _two_leaves | G-PROBE-BEFORE-UNLATCH -> UNCAUGHT by the eight tests of latch_scope (F1) | new: R-READER-YIELDS -> t_latch_scope_two_leaves, yield at 0 | R-LATCH-ESCAPES -> the same, deadlock at 0 | R-READER-LOAD-UNDER-LATCH -> btree_read reader_restarts_on_cold_child | R-COLD-KEPT-LATCHED -> that one, reader_keeps_its_cold_pin and reader_waits_for_load_unlatched | S-IMAGE-LOAD-WAIT-UNDER-INNER -> t_latch_scope_checkpoint and _map, deadlock at 0 and 8 | C-CHAIN-HOLDS-PREVIOUS -> not by the tracker; the scratch test chain_scope counts the extra latch requests | C-CHECK-UNDER-LEAF -> UNCAUGHT by btree_chain, btree_check and chain_scope (F1) | S-IMAGE-READ-UNDER-INNER (A-7b's read of the last image's page under the MapInner's latch) -> UNCAUGHT by t_latch_scope_checkpoint, free_set and this gate's free_scope (F1) | C-CHAIN-YIELD -> the tracker in the scratch test chain_scope, yield at 0; btree_chain passes | C-CHAIN-LATCH-ESCAPES -> btree_chain chain_damage_reads; chain_scope, deadlock at 0
Followups: A-4c-B-F1, A-4c-B-F2, A-4c-B-F3

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `9fed93fb80e368b337a8491d12ee3c6d358531d9`, the replay of `9d0bd8ad060876a9f1f917cba3c40a91edc468d1`. The first verdict (`keep/A-4c-B-r1`), its table of rules and its list of what the tracker cannot see stand. The tracker makes no false report on the code merged since. That code meets the known holes in new places, which go into A-4c-B-F1 below.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, extracted at `c9083254da67f7e534f9905a87cc4b89b7e225ec`, `gate` slot, `CPUWeight=10000`, `CARGO_BUILD_JOBS=4`.
- `fresh-gate: commit 9fed93fb80e368b337a8491d12ee3c6d358531d9`; `fresh-gate: base c9083254da67f7e534f9905a87cc4b89b7e225ec`; `fresh-gate: checks passed (5275 files hashed in 8.30 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 1477 passed, 0 failed, 1 ignored; `latch_scope` 212.8 s wall, 300.7 s CPU.
- Literal last line: `GATE EXIT=0`. Stderr holds one line, `sh: 0: getcwd() failed: No such file or directory`.

## 1. Old against new

`git range-diff` of the card's own commit: every hunk of `tests/` is the same; `src/lib.rs`'s departure lines alone differ. They are true at this tip: the tracker's departure is gone, and the latch-scope paragraph says "the tests' tracker checks the callers (`tests/latch_scope.rs`)". Scope against `75de355f`: the same four files.

## 2. What the scaffold gained, against the tracker

Frame latches are all taken in `FrameLatch`, and map latches in `BodyCell::with`, `take_then` and `LeafParent`, so A-7b's, A-5's and SCALE-1's new code reports through the points the tracker reads. The one form that reports no request, `take_unchecked`, still has diagnostics as its only callers.

| New code | What it holds | The tracker |
|---|---|---|
| `map_leaf`'s latch on the MapInner for the last image's ref (A-7b) | that latch alone | sees it; no other latch is held there |
| the last image's page, read into `spare` (A-7b) | nothing | **cannot see the read**: `map_read_slot` reports nothing. The same holds for M4's older slot read |
| `step2_free` (A-7b) | no latch, no pin | nothing to see; clean at its return |
| a chain's pages (A-5) | one pin and its shared latch | sees each; a chain page has **no rank**, so an order fault on one passes |
| a leaf's chains in `check` (A-5) | nothing | **passes** a walk under the leaf's latch: a load under a tree latch, F1's gap |
| `Body` (SCALE-1) | what the parse held before | the same requests as before |

## 3. On the merged tree

The tree is `cbfbfe6ea603c2fb0ea56c5f8b480cb0b00c22e3`: `git merge-tree` of the scaffold with `de2d945a`.

- **The whole of `nucleus-store` on that tree with nothing added (`cargo test --lib --tests`): 58 binaries, 624 passed, 0 failed, 0 ignored.** `latch_scope` 8, `latch_mark` 5, `buf_latch` 13, `fs_harness` 22, `fs_race` 6, `btree_chain` 4, `btree_check` 18, `free_set` 9, `big` 1.
- The tracker over the new code: this gate's `free_scope`, two whole step 2s with `step2_free`, beside a cold lookup and a writer, the second one after a flip and with a last image (4 seeds of 250 executions), and the implementer's scratch `chain_scope` (two readers, a writer and `check` over a cold chain): no report. Neither proves more than the tracker can see; section 2 names what it cannot.
- The mutants in the header: each one of the first verdict that was run again is caught by the test it named.

## Findings

DEFECT: none that blocks. The first verdict's NIT stands.

## Follow-ups

- **A-4c-B-F1** (tier P, tests only; **before A-4e**, which builds its cursor fixtures on this tracker): narrow the `Lpid(0)` pass (hold the request open and refuse it if no `CreateReady` names that frame); refuse a gate wait while a page is being loaded; refuse a tree page's request under a latch that a `try_latch` won; judge `LoadPublished` and `LoadWaiting` under a tree latch unless the thread is creating, or building or freeing a chain (§5.3 allows A-5-B's and A-5-C's). Kill RESERVE-WAIT-UNDER-INNER, LOAD-WAITS-FOR-GATE, VICTIM-THEN-TREE and WRITER-WAIT-UNDER-LATCH in `latch_scope`, with one fixture in which a flip is pending while a page loads. **Added by this gate:** (a) `map_read_slot` reports its read (a probe point in `src/buf`, as F2 needs too), and the tracker refuses it under any latch (S-IMAGE-READ-UNDER-INNER passes today; the older slot read of the map phase is as blind). (b) A chain's walk under a leaf's latch is refused (C-CHECK-UNDER-LEAF passes `btree_chain` and `btree_check`, and the scratch `chain_scope`). (c) A chain page has a rank, or a fixture of its own: today no test of the tree puts `read_chain` under the tracker, and holding one chain page while asking for the next is no fault to it. The implementer's scratch `chain_scope` (`mw/`, `replay_chain.rs`) is a model. (d) A test that fails when the probe reports a latch free before it is let go: A-4c's NIT-3 left G-PROBE-BEFORE-UNLATCH to this card, the first verdict does not name it, and it passes all eight tests of `latch_scope`. The product is right there; the tracker would be blind for that moment.
- **A-4c-B-F2** (tier P, a probe seam in `src/buf`): report the gate's grant and release and a reservation's taking and end; judge "no latch without the gate it was taken under" for gated operations, and a reservation kept past the call. Kill GATE-BEFORE-LATCHES and FRAME-ESCAPES. The first verdict put it before A-7a, which had merged by then: **before A-7c**.
- **A-4c-B-F3** (tier P, tests only; **before A-4e**, whose index scan with lookups is the first caller that could break it): judge §5.3's "releases … every pin it holds" before an access to another tree. Kill PIN-ACROSS-TREES.

## Not run

The first gate's other own mutants, second seeds, `INSTR` counts and the weakened trackers: the tracker, its fixtures and the probe are byte for byte the ones they ran on. An exhaustive search. Acceptance lines that build were not run apart; the two that only read ran on this tip: `timing words: none; departure lines: gone`, `scope: ok`.
Of the merged tree: no `fresh-gate.sh`, no clippy, no doc tests and no crate but `nucleus-store`; the promotion's gate does that. `free_scope` ran as 4 seeds of 250 executions, because the first run of 1,000 met this gate's own limit of 15 minutes on a loaded host. Six other runs met the same limit: `latch_scope` on the unmutated tree, judged by the whole-crate run above; G-PROBE-BEFORE-UNLATCH, run again in parts to its end; and one binary each of four mutants (C-CHAIN-HOLDS-PREVIOUS, C-CHAIN-LATCH-ESCAPES, S-IMAGE-LOAD-WAIT-UNDER-INNER, S-IMAGE-REF-UNCHECKED), whose other binaries judged them.

Evidence: `~/.cache/nv3-review/gate-A-4c-r2/` (`fresh-B.*`, `mlist`, `logs/`, `crate/`, `nm.py`, `acc.out`).
