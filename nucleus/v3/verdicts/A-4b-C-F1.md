Card: A-4b-C-F1
Class: test
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude Code session 52ca05e3-5271-4178-9da4-0106ed9c0665 (claude-opus-5-6), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the P gate of A-4b-C-F1; it wrote neither the card nor any commit under review
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 61726a39ebb39b01ac20f1e849011c1b76653555
Mutants: the card's 14, each caught by the one test its table names and for the reason it names: REDIST-L-INNER-NC, REDIST-R-INNER-NC, REDIST-P-INNER-NC, REDIST-L-INNER-CA, REDIST-R-INNER-CA, REDIST-P-INNER-CA -> inner_redistribute_after_flip_copies_every_page; COLLAPSE-LEAF-NC, COLLAPSE-LEAF-CA -> collapse_onto_a_leaf_after_flip_copies_the_root; COLLAPSE-PIN-CHILD-ONLY -> collapse_pins_the_roots_cold_mapleaf_before_it_mutates; SPLIT-LEAFROOT-NC, SPLIT-LEAFROOT-CA -> leaf_root_split_after_flip_copies_the_root; FIT-CA-PRUNE -> prune_that_makes_room_after_flip_copies_the_leaf_first; SPLIT-LEAF-CA-PRUNE, SPLIT-LEAF-MARKS-NC -> prune_before_a_split_after_flip_copies_the_leaf_first | the gate's own, 17: 13 caught, 4 UNCAUGHT (ABSORB-NONROOT, REMOVE-ROOT, SWEEP-INNER-PACK, SWEEP-LEAF-PACK-R: A-4b-C-F1-F1)
Followups: A-4b-C-F1-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `61726a39ebb39b01ac20f1e849011c1b76653555`. The six tests make the named change the page's first after the flip, compare image 1 with the bytes at the flip, and close every follow-up of verdicts A-4b-C (06664523) and A-4b-C-B (a8643cb9). No DEFECT. One follow-up of the DATA-LOSS class: at four other first changes a wrong build loses image content and **no test of the crate sees it**. The code is right there today.

## 1. Gate run

- `fresh-gate.sh` run on a test machine by `vm-gate` (COMMON, 2026-12-25 17:45), scaffold's script unchanged, base given as the card's.
- `fresh-gate: commit 61726a39ebb39b01ac20f1e849011c1b76653555`; `fresh-gate: base 7fbe6e6f910e4f7af365af8830e153b50ecd4ba7`; `fresh-gate: checks passed (5320 files hashed in 1.83 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. `run-tests: 127 of 127 ok`; the `test result:` lines sum to 1606 passed, 0 failed, 1 ignored. Then `GATE EXIT=0` and `vm-rc=0`.
- An earlier run on the laptop gave no result: it queued for 1 h 40 and was stopped in its test step by the 2-hour limit of the gate's own background command. It printed no failed test and no `GATE EXIT`. `t_alloc_restart_pool_floor` did not fail in any run.

## 2. Scope and Acceptance

- One new file, 379 lines, sha256 as the card's line 2. Nothing under `src/`.
- Lines 1 to 4 on test machines, each run with `vm-rc=0`: 6 passed; the hash; the control and 14 of 14; lint and format. Line 3's script was taken from the card unchanged and run in two halves through its own row arguments. Line 5, here: `scope: ok`. Line 6 is section 1.
- Merged tree: with scaffold `6f9c89405cf512cb82ac2afc5b4317a988482f43` (which has A-7b-E and A-7b-F1) the merge is clean, the file builds, the 6 tests pass and all 14 rows are caught again.

## 3. The tests, against S-STORE

- **First change.** `Flipped::new` asserts every page dirty in epoch 1, records its bytes under its latch, then flips; one operation follows. In the redistribute it is a pack with no removal of the caller's, so nothing precedes `L`, `R` or `P`; in the collapse the event list shows no other change; in the three inserts it is the leaf's prune, or its split.
- **Comparison.** Image 1 is read from the file through its map, each page verified, and compared by page set and by bytes past the 4-byte `crc` with the recording. Nothing of it comes from the pool after the change.
- **Values, recomputed by hand.** `U` = 4096 - 44 = 4052, and 0.85 `U` rounds down to 3444 (§6.5). Merge: 344 + 15 + 3440 = 3799 > 3444. Rotation: 344 + 15 + 8 x 344 = 3111, and 3455 with a ninth, so 9 children move, leaving 10, 1 and 1 separators. Leaf root: 4100 > 4052, 3 pages (§6.3). Prune (§10.3): the entry at ts 5 below the one at ts 10, watermark 10; 3900 + 100 fits, 3900 + 300 does not, 4 pages. The LPIDs of the MapLeaf test: 4 / 4 = 1 for the root, 3 / 4 = 0 for its child (§4.1). None is copied from the code.
- **Follow-ups of the two verdicts.** All three tests asked for by 06664523 (inner redistribute, collapse onto a leaf, the root's cold MapLeaf) and all three by a8643cb9 are there; none is left out.

## 4. The gate's own mutants

- 17 no-copy rows, by path or page kind, in one build that a variable switches (`own.py`, `own.diff`). Each marks a dirty page at the gate's epoch just before `mutate`, so that `write_guard` finds nothing to copy and the events stay. The control passes. Each ran `write_guard_first_change`, `write_guard_tree`, `btree_space`, `btree_delete`, `btree_split`, `btree_chain_write`, `btree_prune`.
- Caught, 13: FIT-MARKS (by this card's test alone), FIT-ROOT, FIT-NONROOT, ABSORB-ROOT, REMOVE-NONROOT, DELETE-LEAF-PACK, DELETE-INNER-PACK, SWEEP-LEAF-PACK-P, SWEEP-LEAF-PACK-L, FREE-LEAF, FREE-INNER, MERGE-P-LEAF, MERGE-P-INNER.
- `delete` has no prune of its own; its one removal (`delete.rs:505`) is REMOVE-ROOT and REMOVE-NONROOT.
- **UNCAUGHT, 4.** They also pass the crate's other 54 test binaries, run in pairs. A probe of the gate's own, never committed (`probe.rs`, four image tests), passes on the correct build, and each row fails exactly its own probe:

| Mutant | No copy where | Image 1 lacks |
|---|---|---|
| ABSORB-NONROOT | an insert's split is absorbed by an ancestor that is not the root (`write.rs:924`) | that ancestor |
| REMOVE-ROOT | a delete's removal is from a leaf root (`delete.rs:505`) | the root, the whole tree |
| SWEEP-INNER-PACK | the sweep packs two inner pages (`pack_right`, through `pack::step`) | `L`, `R` and `P` |
| SWEEP-LEAF-PACK-R | a sweep's leaf step packs an `R` that has no mark | `R` |

- Today all four go through the shared `mutate`, whose call sites are pinned by other paths, so only an edit that tells the path or the kind apart would lose data. That is why this is a follow-up and not REWORK.

## 5. Findings

- DEFECT: none.
- UNMEASURED: the copy-after forms of the gate's 17 rows; the 13 caught rows on the other 54 binaries.

## Follow-ups

**A-4b-C-F1-F1** (FIX-NOW, DATA-LOSS CLASS, tests only). Four first changes after a flip that no test of the crate has: a non-root ancestor's absorb; a delete from a leaf root; the sweep's pack of two inner pages; the sweep's pack of a leaf `R` without a mark. With the copy dropped there, image `k` loses the page and all 61 test binaries pass. Wanted: four image tests on this card's `Flipped`, as in the gate's `~/.cache/nv3-review/gate-A-4b-C-F1/probe.rs`, each with its no-copy and its copy-after mutant.
