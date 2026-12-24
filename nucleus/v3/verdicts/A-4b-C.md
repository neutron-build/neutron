Card: A-4b-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude Code session 3809e0fd-56b7-4f67-915c-7f2540818ab7 (claude-opus-5-6), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the P gate of A-4b-C and A-4b-C-B; it wrote neither card nor any commit under review
Date: 2026-12-23
Gate-exit: GATE EXIT=0
Commit: 4a8ee45ce62d91ace34d86cf724aad5f5c6e06e6
Mutants: the card's 18, each caught by the one test its table names and at the place it names: O5-FIT-GE, O8-INNER-MERGE-LT -> row_i_pack_inner_at_the_budget; O6-LEAF-MERGE-LT, O7-LEAF-FIT-GE -> row_i_pack_leaf_at_the_budget; G8-NO-SECOND-PIN -> delete_left_case_keeps_the_leaf_pinned; S05-LEAF-COLD-DEPTH-H -> sweep_step_restarts_on_cold_page; S36-PU-COLD-DEPTH -> delete_re_descent_keeps_its_cold_pin; S31-DELETE-MERGED-STICKY, S33-PU-NO-QUARTER, S37-DELETE-REDIST-CASCADES, PU-QUARTER-GT -> delete_re_descents_stop_at_their_rules; S09-NO-R-NO-MAPLEAF, ALSO-DIRTY-NO-L, ALSO-DIRTY-NO-R, S14-COLLAPSE-PIN-ROOT-ONLY -> sweep_pins_a_cold_mapleaf_before_it_mutates; AFTER-ERR-INCLUSIVE -> sweep_rule_sees_nothing_before_a_removed_position; MERGE-L-NO-COPY, MERGE-L-COPY-AFTER -> delete_cascade_after_flip_copies_every_page | the gate's own outside write.rs, 41: 35 caught, 5 UNCAUGHT (REDIST-L-INNER-NC, REDIST-R-INNER-NC, REDIST-P-INNER-NC, COLLAPSE-LEAF-NC, COLLAPSE-PIN-CHILD-ONLY: A-4b-C-F1), 1 not settled (MAP-ENTRY-CA, section 4)
Followups: A-4b-C-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `4a8ee45ce62d91ace34d86cf724aad5f5c6e06e6`. The eight new tests and the strengthened one fail for the reasons they name, their values follow from S-STORE, and the data-loss site `src/btree/pack.rs:575` is now pinned in both forms. No DEFECT. One follow-up: copies that depend on the page kind, which this card does not claim.

## 1. Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, through a shallow `--no-local` clone; scaffold id `f2426f789a65b7798a7f60ec70bdea971237111d`, no `EXTRACT FAILED`. Run in the `prio` slot under `systemd-run --user --scope --quiet -p CPUWeight=10000`, started before the review, `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4b-C`.
- `fresh-gate: commit 4a8ee45ce62d91ace34d86cf724aad5f5c6e06e6`; `fresh-gate: base f2426f789a65b7798a7f60ec70bdea971237111d`; `fresh-gate: checks passed (5216 files hashed in 3.75 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 115 `test result:` lines: 1401 passed, 0 failed, 1 ignored.
- Stderr is one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`; script exit 0.

## 2. Scope

- Two files, `tests/btree_space.rs` and `tests/btree_delete.rs`, +713/-9. Rebuilt from the base, the card's 7 Old/New pairs and its 2 blocks give both files byte for byte.
- The nine removed lines are doc text, one import line and the `with_hook(steer.hook())` line, which now passes a hook that forwards every event to `steer`. No assertion is removed or loosened; `sweep_step_restarts_on_cold_page` (a) gains one. `#[test]` counts: 23 to 28 and 20 to 23.

## 3. Values, recomputed from S-STORE (`recompute.py`)

- `U` = 4052, `F_PACK`·`U` = 3444, `U/4` = 1013 (§6.5, §3.1's layout).
- Leaf rows (§6.5 items 1 to 3): merge at 3444; 9 moved, L 3345; 10 moved, L 3444; 9 moved, 3345; 1 moved, 3444; Full, 3345. All as pinned.
- Inner rows (§6.5's rotation): k 2 at 3444; k 1 at 3150; merge at 3444; k 13 at 3415. All as pinned.
- Re-descents (§6.5 "Inner pages"): (a) 25 moved and no child removed, so none follows; (b) 0 + 15 + 3440 = 3455 does not merge, k is 10, page 16 is left at 344, and a redistribute ends the loop; (c) 1013 is not under `U/4`; (d) 1012 is, and the merge leaves 1042.
- Sweep: MapLeaf = LPID / 4 (§4.1) gives the cold leaf of each case, and §5.6 "Restart" the one restart before a mutation. After the removal, §10.4 step 2 gives the rule no entry of `L` past the position, and there is no `R`.
- Image test: §13 and §4.2 put all fifteen pages in image 1, the five freed ones included. In the left form of the cascade the merges are the first change of pages 11, 10 and 7.
- Two values are the implementation's as well as the spec's reading: the count of gated operations, where a re-descent that packs nothing counts, and the one pin at `Unpinned`, from §5.4's path term. Both are sound pins.

## 4. Mutants

- Method: one tree under `~/.cache/nv3-target/gate-A-4b-C-mut`, tip 4a8ee45c with e815ebf3's `write_guard_tree.rs`, so both cards' tests are present. Before each row every file is compared with the commits' bytes and rewritten where it differs; each edit's old text is count-asserted to occur once. This replaces "one fresh extract per mutant". The controls pass.
- My no-copy rows keep the mark and the `FirstMutation` event, so a kill is the lost copy's and not a missing event's.
- Tree rows ran `btree_space`, `btree_delete` (less its `row_i_pack_inner*` and `row_i_pack_leaf*` tests), `write_guard_tree` and `btree_split`; the first 23 also `btree_prune` and `btree_model`.
- The surviving tree rows were then put into one build, each in its no-copy form, and the 19 test binaries that name the tree ran whole: 154 passed, 0 failed (`mut/comb.out`).
- The four sites of the audit, both forms: all eight caught, `pack.rs:575` here and `write.rs:772`, `:861`, `:950` by A-4b-C-B. MERGE-L-NO-COPY leaves image 1 without 7, 10 and 11; MERGE-L-COPY-AFTER fails at page 7. Each fails `delete_cascade_after_flip_copies_every_page` alone. The site is pinned for a leaf and for an inner page apart (MERGE-L-LEAF-NC, MERGE-L-INNER-NC).
- Caught, no copy and copy after: the delete's removal, the sweep's removal, the merge's `P`, a redistribute's `L`, `R` and `P`, the collapse. FREE-NC is caught. A free changes no byte of its page, so its copy-after form was not run.
- `src/buf`, 14 rows, 13 caught: `needs_copy`'s LPID arm never and always; its MapLeaf arm never, dirty only, and with the take ignored; the copy left empty, half made, with its body header lost, at epoch `e`, not installed; the map entry's no-copy form; an evicted page's record dropped; a claim's header epoch.
- **MAP-ENTRY-CA** (`cmap.rs`, the entry set before its `write_guard`) passes `btree_space`, `write_guard_tree`, `ck_map`, `ck_unit`, `ck_order` and `wb_unit`. My run of it on `ck_reserve` got no machine slot, so its kill is UNMEASURED here. The audit of 2026-12-23 reports the same edit, COPY-AFTER-ENTRY, caught there by `eviction_copies_the_mapleaf_before_the_entry_changes`.
- **UNCAUGHT, five**, all A-4b-C-F1. Their call sites are pinned; what is not pinned is the site's other page kind, or the other MapLeaf. I built no fixture that shows a loss under them.

## 5. Findings

- DEFECT: none.
- Not run: the card's Acceptance lines as such (the gate covers the crate's tests, lint and format; sections 2 and 4 cover the rest).

## Follow-ups

**A-4b-C-F1** (tests only). After a flip, no test has an *inner* redistribute as the first change of its `L`, `R` or `P`, nor a root collapse onto a *leaf* child as the root's first change: with the copy dropped for those kinds alone (`pack.rs:597`, `:601`, `:605`, `:648`) every test binary that reaches the tree passes. Also `sweep.rs`'s collapse with the child's MapLeaf pinned but not the root's (`&[1]` for `&[0, 1]`) passes, since case (d) leaves only the child's MapLeaf cold; that one would be a refused mutation (`Invalid`), not a loss. Wanted: an image test over an inner redistribute, one over a collapse onto a leaf, and a case (e) with the root's MapLeaf cold.
