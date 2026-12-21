Card: A-4b
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 Code review sub-agent (Claude Opus 5.5, claude-opus-5-5), session 5e06f542-a394-41de-8724-b025dae90d47, launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the gate of card A-4b; it wrote neither the card nor any commit of the branch, and is not the orchestrator
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: c95dcca5c4c1ddefddd88ed0e44077fcd103c2d8
Mutants: each row on its own fresh `git archive c95dcca5 nucleus/v3 nucleus/v2 | tar -x -m` extract at one path, exact count-asserted edits (script `~/.cache/nv3-review/gate-A-4b/mut/apply.py`), nucleus-store's fingerprints and artifacts deleted from a copy of the gate's target before each row, one row at a time, CARGO_BUILD_JOBS=4, `btree_delete` whole every row | PRISTINE (before, between, after) -> btree_delete 15 passed, tree_model_exact_delete 1 passed, btree_check 18 passed | PACK-DROP-LAST -> row_i_pack_leaf (`btree_delete.rs:421`), tree_model_exact_delete (`btree_model.rs:607`) | PACK-OVERFILL -> row_i_pack_leaf (`:415`), row_i_pack_inner (`:578`) | PACK-SEP-STALE -> row_i_pack_leaf (`:443`), tree_model_exact_delete | LEAK-ON-PACK -> row_i_lpid_exact_s2 (`:1550`), tree_model_exact_delete | FREED-FRAME-WRITTEN -> row_i_lpid_exact_s2 (`:1560`), free_order_events (`:1085`) | MERGE-INNER-NO-SEP -> row_i_pack_inner (`:585`) | SKIP-APPLIED -> pack_skip_changes_nothing (`:761`) | DELETE-SIZE-CHECK-OFF -> delete_size_checks_every_page_size (`:1118`) | DELETE-SAFE-LAX -> delete_coupling_keeps_the_parent_it_needs (`:1264`, at B) | DELETE-PACK-LEFT-FIRST -> delete_coupling_keeps_the_parent_it_needs (`:1267`, at C) | DELETE-NO-PACK -> delete_coupling_keeps_the_parent_it_needs (`:1267`), row_i_lpid_exact_s2 (`:1550`) | DELETE-RESTART-AFTER-MUTATION -> t_delete_pins_freed_mapleaf_first (`:172`, the delete answered an error) | FREE-BEFORE-UNMAP -> free_order_events (`:1085`) | FREE-LEAVES-DIRTY -> freed_held_page_is_clean (`:352`), free_order_events (`:1085`) | CHECK-ONE-CHILD-REFUSED -> check_accepts_a_one_child_inner_page (`btree_check.rs:607`) | COLLAPSE-KEEPS-CHILD -> row_i_root_stable_collapse (`:1406`) | FREE-SKIPS-WRITE-GUARD -> free_after_flip_copies_the_page (`:985`) | MERGE-KEEPS-LEFT-SEP -> row_i_lpid_exact_s2 (`:1556`) | COLD-NEIGHBOUR-PIN-DROPPED -> delete_restarts_on_cold_neighbour (`:1353`) | SPLIT-OFF-BY-ONE, SEP-NOT-UPDATED, ROOT-MOVES, FREE-OUTSIDE-OP -> not run by the gate (worker's report only) | gate's own G1 REDIST-R-NO-COPY (a redistribute marks `R` dirty without `write_guard`) -> UNCAUGHT (A-4b-F1) | G2 REMOVE-NO-COPY (a delete with no pack marks its leaf dirty without `write_guard`) -> UNCAUGHT (A-4b-F1) | G3 MERGE-P-NO-COPY (a merge marks `P` dirty without `write_guard`) -> free_after_flip_copies_the_page (`:985`) | G4 INNER-FIT-INDEX (the inner prefix's fit adds `R`'s separator `k`, not `k − 1`) -> UNCAUGHT (A-4b-F2) | G5 INNER-RIGHT-CHILD (`L`'s new right child is `R`'s child `k + 1`) -> row_i_pack_inner (`:607`), pack_skip_changes_nothing (`:867`) | G6 DUE-LE (a pack is due at `used ≤ U/4`) -> UNCAUGHT (A-4b-F2) | G8 NO-SECOND-PIN (D5's left case re-pins the leaf after the neighbour's latch, holding no pin across the release) -> UNCAUGHT (A-4b-F3) | G9 COLLAPSE-ROOT-NO-COPY (the collapse marks the root dirty without `write_guard`) -> UNCAUGHT, equivalent here (below) | G10 FREE-BEFORE-UNLINK (the merge frees `R` before it rebuilds `P`) -> UNCAUGHT, equivalent in effect (below)
Followups: A-4b-F1, A-4b-F2, A-4b-F3

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `c95dcca5c4c1ddefddd88ed0e44077fcd103c2d8`, gated at tier P (Opus), tier R depth as the brief scoped it. The card is `cards/A-4b.local.md` at sha256 `44bc9553d3fe211d30e7d937124202e69e866b252e98aa2cd38a32027dc0a041`; spec S-STORE draft 7.28. The code matches the card and the spec on every point I checked, and every mutant the card names that I ran is caught. Two of my own mutants survive on the data-loss line (§4.2/§5.6): a redistribute or a plain delete that skips `write_guard`'s copy after a flip. The code calls `mutate` correctly at both sites, so they are test gaps, not defects. A gate-only test kills both (A-4b-F1). The other survivors are a boundary and an inner-pack index that uniform fixtures cannot see (A-4b-F2), and a concurrency window (A-4b-F3). All three follow-ups are tests-only.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through the shallow `--no-local` clone with hooks off, never the card's copy and never in the worker's worktree. Printed scaffold id `c4bed71421a0f48a092a590d305486bd0f109bdb`; no `EXTRACT FAILED`. The run was started at once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-A-4b` and `CARGO_BUILD_JOBS=4`, host load 44 at the start. The extract was removed afterwards.
- `fresh-gate:` lines: `commit c95dcca5c4c1ddefddd88ed0e44077fcd103c2d8`; `base c4bed71421a0f48a092a590d305486bd0f109bdb`; `checks passed (5199 files hashed in 6.91 s)`; `2 file(s) matched through their eol conversion`.
- STEP lines: test 0, clippy 0, fmt 0, deny 0, wasm32 0, relbuild 0, core-paths-selftest 0, enforcement-tests SKIPPED (no scripts/ or tools/ change), api-surface-selftest 0, api-surface 0. Literal last line: `GATE EXIT=0`. No load or zombie rows. Evidence: `~/.cache/nv3-review/gate-A-4b/fresh-gate.{out,err}`.
- In the gate's test step `btree_delete` ran 15 passed in 30.17 s, under load. Unloaded it takes 8.2 s, and `tree_model_exact_delete` 4.1 s (Limit 10 met).

## Scope

`git diff nucleus/v3-scaffold...c95dcca5 --stat` shows 12 files, +4071/−212, every one in Touch only. No commit of the three (29ae3296, 9c42f36e, c95dcca5) holds a path under `cards/`, which confirms the worker's stray-file anomaly ended before any commit. No protected path changed. `write_guard_tree.rs`, `ck_reserve.rs` and Limit 2's test files are unedited and pass in the gate run. No `unsafe`, `unwrap`, `expect`, `panic!`, `allow`, TODO or truncating `as` was added under `src/`, and every new pub item is documented.

## The orchestrator's five points

1. **Every changed page passes `mutate` first; both halves of the free go through `write_guard`.**
   - Holds at every site. `delete`'s removal: `remove` calls `mutate` before `leaf_remove`.
   - `apply`, merge: `mutate(L)`, then L is rebuilt; `mutate(P)`, then P is rebuilt; then `free::lpid(R)`, whose F1 is `mutate(R)`.
   - `apply`, redistribute: `mutate` then rebuild for L, then for R, then for P's separator.
   - `collapse`: `mutate(root)`, then the rebuild, then `free::lpid(child)`.
   - The free: F1 is `mutate`; F2 is `Pool::set_entry`, which reaches `set_entry_locked` and so `write_guard` on the MapLeaf (`cmap.rs:1111`). Then F3 `mark_freed`, F4 `supersede`, F5 `release_lpid`, then `Freed`. That is §4.2 and `A-3c:506`'s order.
   - Copy-skipping mutants, as asked:
     - Skipping the copy for the merge's `P` (G3) or the merged-away `R` (FREE-SKIPS-WRITE-GUARD) is caught by `free_after_flip_copies_the_page`.
     - Skipping it for a redistribute's `R` (G1), or for a delete with no pack (G2), is **caught by no test**. A gate-only test (`~/.cache/nv3-review/gate-A-4b/mut/gate_extra.rs`, about 40 lines, appended to an extract and not committed) passes on the pristine code and fails under each one: under G1 image 1 maps `[1, 3]` against `[1, 2, 3]`, so page 2's epoch-1 content is lost; under G2 it maps `[2, 3]`. This is the finding behind A-4b-F1.
     - Skipping the collapse's root copy (G9) is equivalent in this card. `collapse` runs only after a merge in the same operation, which has already mutated `P`, the root, at `e`, so `write_guard` never copies there. It goes live when A-4b-B calls `collapse` alone: A-4b-B's author should pin it there.
2. **`descend` is W3–W4 moved.** A text diff of the Base's `attempt` W3–W4 against `descend` differs only in:
   - `args.root`/`args.key` passed as parameters;
   - `loop` becoming `while depth < stop`, which is the same loop at `u32::MAX`;
   - the release, which `policy` now chooses. `Safe::Insert` evaluates `page::is_safe` exactly as before, and `InsertEarlyRelease` short-circuits as `args.early_release ||` did.

   `insert`'s path is unchanged, and Limit 2's binaries pass unedited in the gate run.
3. **`pack.rs` against §6.5.**
   - Leaf merge: iff `used(L)+used(R) ≤ ⌊0.85·U⌋`, then L's cells and R's cells.
   - P after a merge: L's cell is removed and the slot after it repointed to L, or the right child becomes L. This is the separator between L and R, the correction in Notes (i). See SF-6.
   - Leaf redistribute: the longest prefix with `used(L) ≤ budget`, and the separator is `shortest_separator(last moved, first kept)`.
   - Inner merge: `+ 14 + len(sepP)`; L becomes `L ++ (L.right, sepP) ++ R`, with R's right child.
   - Inner redistribute: acc starts at `used(L) + cost(sepP)` and adds R's separators `0..k−2`. L gains `(L.right, sepP)` and `R[..k−1]`, and its right child is `R[k−1].child`. `R[k−1].sep` rises. R keeps `R[k..]` and its right child.
   - Skip: `inner_replace_sep` on a copy of P, and `false` means `Skipped`, with nothing applied.
   - `collapse` is true iff P is the root and the merge leaves it no cell.

   Every sentence holds. `delete.rs` follows D1–D7 in order:
   - D1: the poison check, then `K_MAX` through `fail_stop` before the gate.
   - D2: the gate. D3: `descend` under `Safe::Delete`.
   - D4: `leaf_find` and the removal on an owned copy; an absent key mutates nothing.
   - D5: a pack is due iff `leaf_at ≥ 1` (the parent is held) and the copy's `used < U/4`. The right neighbour is chosen, or the left one when the leaf is the rightmost child, or none when it is the only child.
   - D6–D7: `step` (pin the MapLeafs, `PackReady`, the removal, `apply`), or `pin_mapleafs([leaf])`, then `remove`.
4. **Concurrency and latch order.**
   - `Safe::Delete` keeps at most `[parent, child]`. It drops the parent unless the child is a leaf with `used − Q < U/4`, which matches Work 4's table; an inner child never keeps its parent.
   - Right case: R is latched after L (P, L, R).
   - Left case: a second pin on the leaf, then `pin_resident(left)` (a restart if it is cold, with the second pin dropped first). Then the leaf's `Held` is dropped while P stays exclusively latched, the left neighbour is latched, then the leaf again. That is §6.5's "latches the neighbour and then the leaf", and §6.2's depth-then-left-to-right order.
   - Every pin taken under an exclusive inner latch is `pin_resident`, which never loads. `pin_mapleafs` restarts on a cold MapLeaf before any mutation. Under latches the only I/O is `write_guard`'s claim, which §5.6 "Reserve" sanctions.
   - The cold neighbour's restart depth `leaf_depth + 1` keeps its pin past the retry's leaf, and `passed` drops it once the neighbour is latched.
   - No latch is held across an I/O wait the spec forbids.
5. **Mutants.** I ran 19 of the card's 23 (the four not run are above) and 9 of my own; the table is above. Each survivor and its reason:
   - **G1, G2: real.** Shown by the gate-only test above. A-4b-F1.
   - **G4: real.** With R's separators of unequal lengths, the prefix's fit counts the wrong separator, so `L` can pass `F_PACK·U` (PACK-OVERFILL's effect) or take too few cells. Every inner fixture (`row_i_pack_inner`, and the skip test's inner form) uses separators of one length, so no test sees it. A-4b-F2.
   - **G6: real at the exact boundary.** It packs a leaf whose `used` is exactly `U/4` after the removal, against §6.5's "`used < U/4`". Every delete fixture uses cells of cost 100, so `used` never equals 1013. A-4b-F2.
   - **G8: real under eviction.** Without the second pin, an eviction between the leaf's release and its re-latch makes `pin_resident` answer cold. The delete then fails with `Internal` and poisons the store, where it should have completed. No test evicts in that window. A-4b-F3.
   - **G9: equivalent here** (point 1).
   - **G10: equivalent in effect.** Freeing R before P is rebuilt changes nothing anyone can see. P and R stay exclusively latched to the end of the operation, so no reader reaches R through P. The gate is held, so no flip lands in between. A re-allocation of R's LPID must latch R's frame, so it waits. The code as written keeps §5.6's "after removing it", and no test is needed.
   - The sweep beyond these rows was by reading:
     - (4) Swapping F2 and F3 is equivalent: `step` pins the freed page's MapLeaf among `to_dirty`, so F2 still finds it resident.
     - Making `Safe::Delete`'s `<` a `≤` only keeps the parent in one more case: more latching, never less, so it is safe.
     - Every other condition, range bound and step order in `make`, `apply`, `step`, `free::lpid` and `latch_neighbour` is pinned by a caught row above.

## NITs

- NIT: `row_i_pack_inner`'s `answers(…, "{case}: leaf {j}'s key reads")` (`btree_delete.rs:653`) passes a plain `&str`, so the message prints `{case}` and `{j}` literally.
- NIT: `descend`'s `Safe::Delete` arm reads `page::header(&child.page)?` without `damaged(named, …)`, so that error does not name the page, unlike the rest of W4.
- NIT: the worker's forms for SPLIT-OFF-BY-ONE, SEP-NOT-UPDATED, ROOT-MOVES and FREE-OUTSIDE-OP rest on its report alone.

## SPEC items for the spec batch

- **SF-6** (§6.5 "Merge"): "Remove `R`'s separator and child pointer from `P`" can be read as the separator to R's right. In the (child, sep) layout that reading keeps `sepP`, under which the merged keys do not lie, and breaks I-TREE (mutant MERGE-KEEPS-LEFT-SEP). Proposed wording: "remove the separator between `L` and `R`, and `R`'s child pointer".
- **SF-7** (§6.5 "Who calls pack", the left case): "it releases the leaf and, still holding the parent exclusively, latches the neighbour and then the leaf" does not say that the leaf stays pinned across the release. Without the pin, the leaf can be evicted and then found cold under P's exclusive latch, where §5.3 forbids a load and §5.6 forbids a restart only after a mutation. The code keeps a second pin (card D5). Proposed: "releases the leaf's latch, keeping its pin".
- The card's SF-1 to SF-5 stand as written.

## Follow-ups

- **A-4b-F1** (tests-only: `crates/nucleus-store/tests/btree_delete.rs`; P tests, the data-loss line). `write_guard` after a flip, for every page the delete and the pack step change besides a merge's. On `WbFile` at `store_at_floor(34, FANOUT, 1, 3)`, record every page's cells while all are dirty in epoch 1, call `s1_flip`, then:
  - (a) a root over two leaves of 20 cells of cost 100: delete the first key, with no `PackReady`;
  - (b) a root over leaves of 10 and 30 cells: delete the first key, which gives `Redistributed { moved: 25 }` and changes L, R and P.

  After each, `s1_checkpoint` and `s2_tree_pages`: image 1 maps every page, each holding its recorded epoch-1 cells, and `leak_check` holds. It must kill G1 (a redistribute's R, or likewise L or P, marked dirty without `write_guard`) and G2 (the no-pack removal without `write_guard`). The gate's draft is `~/.cache/nv3-review/gate-A-4b/mut/gate_extra.rs`, and the mutants' forms are in `mut/apply.py`.
- **A-4b-F2** (tests-only: `btree_delete.rs`). The pack plan's boundaries that uniform fixtures cannot see:
  - (a) an inner redistribute whose R separators have unequal lengths, for example a long `R[0]` and short later ones, with §6.5's fit written in the test, so that counting the wrong separator changes `moved` or passes the budget (kills G4);
  - (b) a delete whose leaf's `used` after the removal is exactly `U/4`, which does not pack, and one byte under, which does (kills G6);
  - (c) a leaf with `used − Q` exactly `U/4`, whose parent is released (`pins_on(root)` 0 at `FirstMutation`), and one byte under, whose parent is kept.
- **A-4b-F3** (tests-only: `btree_delete.rs`; or A-4c's, if its author prefers it there). D5's second pin in the left case. On `WbFile`, a delete in a rightmost leaf that packs with its left neighbour. A pool hook at the leaf's `Unpinned` that follows the drop of its first latch (after the left neighbour is pinned) calls `evict_out` on the leaf from the hook. With the second pin the eviction is refused, and the delete answers `Removed` with `check()` and `leak_check` passing. Under G8 (the second pin taken only after the neighbour's latch) the delete fails with `Internal`.
- For A-4b-B's author (not a card): when `collapse` runs alone after the traversal's pack, its root mutation is the root's first in the epoch. Pin G9 there with a collapse-after-flip image test.
