Card: A-4b-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 Code review sub-agent (Claude Opus 5.5, claude-opus-5-5), session 047de219-3d09-442b-a1b5-eceb3dfeb084, launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the gate of card A-4b-B; it wrote neither the card nor any commit of the branch, and is not the orchestrator
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: e6b54c6cfe624b6c6c2c53fe8c3a50a24210c77e
Mutants: each row on its own fresh `git archive e6b54c6c nucleus/v3 nucleus/v2 | tar -x -m` extract at one path, exact count-asserted edits (`~/.cache/nv3-review/gate-A-4b-B/mut/apply.py`), nucleus-store's fingerprints and artifacts deleted from the gate's mutant target before each row, one row at a time, CARGO_BUILD_JOBS=4; `btree_space` whole every row (with the gate's two image tests appended, `mut/gate_extra.rs`), plus `btree_delete` and `btree_model` for every delete.rs row | PRISTINE (before, after) -> btree_space 11+2 passed, btree_delete 19, btree_model 4 | 1 PACK-OFF -> row_i_space_height_4 (`btree_space.rs:1856`), sweep_step_shape (`:827`) | 2 SKIP-UNCOUNTED -> row_i_space_forced_skip (`:2215`) | 3 SWEEP-PACK-LEFT -> row_i_space_height_4 (`:2054`), sweep_visits_every_leaf_once (`:1066`) | 4 CASCADE-ONE-LEVEL -> row_i_space_height_4 (`:1855`), sweep_visits_every_leaf_once (`:1065`) | 5 JUNCTION-SKIP -> row_i_space_height_4 (`:1855`), sweep_resumes_mid_cascade (`:1166`) | 6 SWEEP-DROPS-PARENT -> sweep_step_shape (`:826`) | 7 SWEEP-NO-ADVANCE -> sweep_visits_every_leaf_once (the 64-call budget), sweep_step_shape (`:847`) | 8 FENCE-WRONG -> sweep_visits_every_leaf_once (`:1065`), row_i_space_height_4 (`:2042`) | 9 SWEEP-NO-COLLAPSE -> sweep_collapses_a_one_child_root (`:651`) | 10 DELETE-NO-CASCADE -> delete_cascades_to_the_root (`:1682`) | 11 EMPTY-RIGHT-NO-ADVANCE -> sweep_passes_an_empty_leaf (the budget) | 12 SWEEP-COLD-PIN-DROPPED -> sweep_step_restarts_on_cold_page (`:1594`, pins 0) | 13 COLLAPSE-ROOT-NO-COPY -> sweep_collapse_after_flip_copies_the_root (`:1332`) | gate's own G1 REMOVE-MARKS-NO-COPY (the sweep's own removals mark the leaf dirty without `write_guard`) -> UNCAUGHT by the card's tests; killed by the gate-only image tests (A-4b-B-F2) | systematic sweep: S01 NO-TREE-END-SHORTCUT -> sweep_step_shape (`:908`) | S02 NO-LEVEL-CHECK -> UNCAUGHT (A-4b-B-F3) | S03 FENCE-SHALLOW -> UNCAUGHT; gate-only test kills it (A-4b-B-F3) | S04 LEAF-KEEP-GRANDPARENT -> 4 tests (drift error) | S05 LEAF-COLD-DEPTH-H -> UNCAUGHT; gate-only test kills it (A-4b-B-F4) | S06 AFTER-INCLUSIVE -> UNCAUGHT; gate-only test kills it (A-4b-B-F3) | S07 FROM-EXCLUSIVE -> UNCAUGHT; gate-only test kills it (A-4b-B-F3) | S08 NEXT-AFTER-DELETE -> UNCAUGHT, equivalent (below) | S09 NO-R-NO-MAPLEAF -> UNCAUGHT (A-4b-B-F4) | S10 NO-ALSO-DIRTY -> UNCAUGHT (A-4b-B-F4) | S11 LEAF-ROOT-NEGATE -> 10 tests | S12 CASCADE-START-3 -> 9 tests | S13 LEVEL-INDEX-SHIFT -> 6 tests | S14 COLLAPSE-PIN-ROOT-ONLY -> UNCAUGHT (A-4b-B-F4) | S15 COLLAPSE-NO-RECHECK -> sweep_collapses_a_one_child_root (`:651`) | S16 FINISH-NO-QUARTER -> sweep_visits_every_leaf_once (`:1065`), row_i_space_height_4 (`:2042`) | S17 FINISH-SKIP-UNCOUNTED -> UNCAUGHT (A-4b-B-F3) | S18 JUNCTION-SKIP-UNCOUNTED -> UNCAUGHT (A-4b-B-F3) | S19 JUNCTION-NO-QUARTER -> UNCAUGHT (A-4b-B-F3) | S20 JUNCTION-LEVEL-SAME -> row_i_space_height_4 (`:1855`) | S21 JUNCTION-LEAF-NEGATE -> 3 tests | S22 JUNCTION-NO-RIGHTMOST-CHECK -> UNCAUGHT, equivalent (below) | S23 SIBLING-ALWAYS-RIGHTMOST -> 7 tests | S24 REMOVE-FORWARD -> row_i_space_height_4 | S25 COPY-REMOVE-FORWARD -> row_i_space_height_4 | S26 CHECK-MARKS-DUP -> UNCAUGHT; gate-only test kills it (A-4b-B-F3) | S27 CHECK-MARKS-PAST -> UNCAUGHT, error class only (A-4b-B-F3) | S28 POS-ON-RETRY -> sweep_step_restarts_on_cold_page (`:1509`), row_i_space_height_4 | S29 DELETE-NO-HEIGHT-GUARD -> delete_cascades_to_the_root (`:1696`), t_free_in_the_pack_s_operation (`btree_delete.rs:1689`) | S30 DELETE-START-3 -> delete_cascades_to_the_root (`:1682`) | S31 DELETE-MERGED-STICKY -> UNCAUGHT (A-4b-B-F4) | S32 PU-ROOT-GT -> UNCAUGHT, equivalent single-threaded (below) | S33 PU-NO-QUARTER -> UNCAUGHT (A-4b-B-F4) | S34 PU-NO-ONLY-CHILD -> UNCAUGHT, equivalent (below) | S35 PU-KEEP-CHILD -> delete_cascades_to_the_root (`:1682`) | S36 PU-COLD-DEPTH -> UNCAUGHT (A-4b-B-F4) | S37 DELETE-REDIST-CASCADES -> UNCAUGHT (A-4b-B-F4) | S38 PU-NEVER-MERGED -> delete_cascades_to_the_root (`:1682`) | S39 FINISH-HOLD-DEEPER -> UNCAUGHT, A-4c's (below)
Followups: A-4b-B-F1, A-4b-B-F2, A-4b-B-F3, A-4b-B-F4

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `e6b54c6cfe624b6c6c2c53fe8c3a50a24210c77e`, gated at tier P (Opus) to tier R depth. The card is `cards/A-4b-B.local.md` at sha256 `577939e1cb8565bc7319f41f81e3335b89bdb336183d28795aa76e80b0b31617`, which is the launch text with the Limit 5 edit. The spec is S-STORE draft 7.28 (sha256 `0101639d…`).

- **The traversal is right.** The leaf step, `finish`, the junction walk and the delete's re-descent match §10.4 and §6.5 sentence by sentence. Every page they change passes `mutate` before its first changed byte. The token changes only after its operation has ended. All 13 card mutants are caught by the tests the card names.
- **One spec deviation, inert today.** §9.2 (S-PI, in the base draft) says a GC sweep step whose descent passes the height bound ends with 53200 *without* the poison mark. `sweep_step` fail-stops every error, the height bound's included, because card Work 4 says "every error ends through `fail_stop`". The fix needs `op.rs`, which is outside Touch only. Nothing calls `sweep_step` yet: B-3 builds the job, and §15.1 judges HEIGHT-SKIP-POISONS at B-3 "with the real sweep". So this is a src follow-up due before B-3 (A-4b-B-F1), not REWORK.
- **The rest are test gaps.** The systematic sweep left 20 survivors. Four are equivalent or belong to A-4c. Each of the others is a gap in the tests, not in the code. That includes the data-loss line: the sweep's own removals after a flip have no image test (G1). I wrote gate-only tests that kill G1, S03, S05, S06, S07 and S26 against the pristine code, which shows each is a real behaviour change and not equivalent. They are the models for A-4b-B-F2 to F4, all tests-only.

## Gate run

- I extracted the scaffold's `fresh-gate.sh` and `git-env.sh` through the shallow `--no-local` clone with hooks, replace refs and grafts off. The printed scaffold id was `daad59775ae02a9b59ef8cac11edea6e64993e83`, with no `EXTRACT FAILED`.
- I ran it at once under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-A-4b-B` and `CARGO_BUILD_JOBS=4`. The extract was removed afterwards.
- `fresh-gate:` lines:
  - `commit e6b54c6cfe624b6c6c2c53fe8c3a50a24210c77e`
  - `base daad59775ae02a9b59ef8cac11edea6e64993e83`
  - `checks passed (5203 files hashed in 1.59 s)`
  - `2 file(s) matched through their eol conversion`
- STEP lines: test 0, clippy 0, fmt 0, deny 0, wasm32 0, relbuild 0, core-paths-selftest 0, api-surface-selftest 0, api-surface 0. The literal last line was `GATE EXIT=0`, and stderr was empty. No load or zombie rows appeared. Evidence is in `~/.cache/nv3-review/gate-A-4b-B/fresh-gate.{stdout,stderr}`.
- Limit 8 (run time): unloaded, `btree_space` runs in 0.10–0.13 s on every pristine and mutant row.

## Scope (Limit 2, lint, lib.rs)

- **Files.** `git diff nucleus/v3-scaffold...e6b54c6c --stat` shows 5 files, +3768/−18, all in Touch only. The two commits are e80ab4d2 (src) and e6b54c6c (tests), and both subjects use the card's prefix.
- **Limit 2.** `write.rs`, `pack.rs` and `free.rs` have an empty diff. `delete.rs` changes only Work 5's loop, the `First`/`Redescent` plumbing and `pack_under`. D1–D7's logic is unchanged: only their return value now also carries `merged` and `height`. `btree_delete` (19) and `btree_model` (4) pass unedited.
- **lib.rs.** Only `//!` lines change, exactly Work 6's block.
- **Lint.** No `unsafe`, `unwrap`, `expect`, `panic!`, `allow`, TODO or truncating `as` was added under `src/`. The two bare subtractions (`h - level`) each sit behind a `level < h` or `level >= h` guard. Every new pub item carries its §.
- **Tests.** The tests use no timing words, and no oracle calls `pack.rs`, `sweep_step` or `delete` to compute an expected value. `NoGc` and `OldVersions` belong to the test.

## The orchestrator's six points

**1. The data-loss line.**
- **Every changed page passes `mutate` first.** Each page the sweep or `pack_under` changes goes through `mutate` (`write_guard`) before its first changed byte:
  - the sweep's removals, through `remove_marks` → `mutate`, both with `R` (inside `pack::step`'s closure, after its MapLeaf pins and `PackReady`) and without `R`;
  - every pack, through A-4b's `apply` → `mutate_at`;
  - the collapse that `finish` runs alone, through `pack::collapse` → `mutate_at(root)`.
- **Mutant 13 is caught.** I ran it myself: COLLAPSE-ROOT-NO-COPY fails `sweep_collapse_after_flip_copies_the_root` at `:1332`, because image 1 does not hold the root's epoch-1 cells.
- **The other first-in-epoch path the sweep adds** is its own removals. In a leaf step without `R`, or in a `Full` or `Skipped` pack, a removal is the page's only mutation. My G1 makes `remove_marks` mark the page dirty without `write_guard`, keeping the `FirstMutation` event. **No card test catches it.** Two gate-only image tests (`mut/gate_extra.rs`) kill it: a leaf root whose older versions the sweep removes after `s1_flip`, and a `Full` pack whose marks are all in `R`. Both pass on the pristine code. The code is right and the test is missing: A-4b-B-F2.
- `pack_under`'s packs go through the same `pack::step`/`apply` that A-4b's image tests already cover.

**2. The traversal against §10.4.**
- **S1.** It descends with nothing released (`descend(…, None, u32::MAX, h_max)`) and reads the fence from the path: the separator right of the routed child, at the deepest inner page that has one. Then it drains every page above `P`, so the path is `[P, L]` or `[L]`.
- **S2.** `R` is latched after `L`, only through `latch_right_after`. A cold `R` restarts with depth = path length + 1.
- **S3.** The marks are the rule's, over owned copies. `L`'s list starts strictly after `x`, or at `f`.
- **S4.** The next position is read from the cells before any deletion. An empty `R` gives `From(separator)`. No `R` gives `After(L's last)`, or keeps the position for an empty `L`.
- **S5.** With `R`, the removals run in `pack::step`'s closure and the plan is made on the copies. Without `R`, the step pins the MapLeaf and then removes. The skips are counted once, after `Done`.
- **S6.** As the card states it.
- **`finish`** runs items 1–3 in order: one collapse per call, the level going down while the root is still one-child; then going up through rightmost children; then a right pack only under `U/4`. `Merged` or `Redistributed` starts the junction walk.
- **The junction walk** stops at a leaf with the position kept. It packs an inner `c` under `U/4` with `c_r`, and otherwise ends.
- **"End"** sets `From(fence)`, and `Done` exactly when the fence is tree end.
- **The level is right after a collapse inside `pack::step`.** A level at or above `h` names the root, which then holds `X`'s content.
- **Restarts and cold siblings.** `pos` is written only after `Op::run` answers `Done`, so a restart or an error cannot move it. S28 is caught by `sweep_step_restarts_on_cold_page` (a).
- **No skipped or revisited leaf, and no endless loop.**
  - Every End moves the position to a separator strictly right of the routed path.
  - The junction walk keeps the position only after a pack that gave `L`'s level-1 ancestor chain a new right sibling, so the next leaf step has an `R`.
  - A one-child collapse shortens the tree, and its level counts down by one per call, never below 2 (the level stays at or above the height).
  - An empty `R` passes by its separator.
  - I found no case where the position goes back past an entry that was processed and still exists.

**3. delete.rs.**
- D1–D7 are unchanged in logic.
- `pack_under` re-descends the whole path toward the key and re-checks, against the pages as found now: `level ≥ h` (the root), the page's kind, `used(X) ≥ U/4`, and the parent's only child. Only then does it release the pages below `X` and call D5's `latch_neighbour`, with cold depth = path length + 1.
- These are the checks Q3 needs after another writer's split or collapse between the operations. The only concurrency-dependent one is the root check, and it is equivalent single-threaded (S32, below).
- The loop's own guard, `level < height` using the previous operation's height, can only stop early after a concurrent root split. That is conservative, and I rule it acceptable.

**4. Latch and pin order.**
- Every call and every re-descent is one fresh top-down descent.
- Pages are released latch-then-pin, as `Held` drops: above `P`/`G`/`X` first, then below.
- A sibling is latched only after its left neighbour and with nothing deeper held: `truncate(2)` runs before `pack_right`. The exceptions are D5's left form, which is A-4b's and unchanged, and `pack_under`, which keeps the ancestors above `G` exclusively latched. That is legal top-down holding and costs only concurrency.
- Every restart releases everything (`op.restart`), and `pin_resident` never waits for I/O. No latch is held across a forbidden wait.
- One caution: `GcStep::marks` runs under `P`, `L` and `R` held exclusively and under the gate, so B-3's rule must not wait or do I/O. See the NITs.

**5. Scope, lint and lib.rs:** clean, as above.

**6. Mutants.** All 13 card rows were run by the gate, not taken from the worker's report. Rows 1–5 were applied to `sweep.rs` itself; row 13 to `pack.rs` in the extract. I also ran my own G1 and the systematic sweep S01–S39, which covers the card's categories (1)–(7). Category (3)'s "mark before the latch of `R`" cannot be written, because the rule takes `R`'s cells as input. Its "next position after the deletions" is S08.

## Survivors judged equivalent or not this card's

- **S08 NEXT-AFTER-DELETE** (the next position read after `R`'s removals): equivalent. Every marked cell is removed in the same operation, `Full` and `Skipped` included (`pack::step` runs the removals before `apply`). So `After(last kept)` and `After(last)` select the same remaining entries. For an `R` emptied by its marks, `From(separator)` routes to the same page with no entries past it.
- **S22 JUNCTION-NO-RIGHTMOST-CHECK:** equivalent. Without the check, `pack_right` meets no right sibling and answers `Done(None)`, which is the same End.
- **S34 PU-NO-ONLY-CHILD:** equivalent. `latch_neighbour` answers `Where::Only` → `Done(None)` → nothing changed.
- **S32 PU-ROOT-GT** (`level > h`): equivalent single-threaded, because the loop's `level < height` guard holds. Under a concurrent root collapse between a delete's operations, the mutant fail-stops with an internal error, so the check is load-bearing only there. **For A-4c's author:** its race fixtures should include that window.
- **S39 FINISH-HOLD-DEEPER** (`X_r` latched with the pages below `X` still held): no single-threaded test can see it. It is an I-LATCH scope violation, which A-4c's latch-scope tracker must catch. **For A-4c's author:** apply it, and the same edit in `junction`, as a PACK-RIGHT-FIRST-style mutant.

## Rulings on the worker's judgement calls

- **S1's fence in the leaf step** (read, but used only for a leaf root's `From(fence)`, which is `None` by construction): accepted. It is equivalent to `From(None)`. The only cost is one inner-page route per step.
- **A token with `cascade.level < 2` is `Invalid` through `fail_stop` before the gate:** accepted, as §9.2's XX000 for a check a correct engine never fails. S13 and S21 hit it. It is untested directly: S02, in A-4b-B-F3.
- **Marks must be strictly ascending:** accepted, and required. S26 shows that a repeated index otherwise removes an unmarked cell silently. A rule's bug would then be data loss.
- **The delete loop's `level < height` pre-check:** accepted (point 3).
- **`C_max` and the wb store's floor:** accepted.

## NITs

- NIT: `GcStep`'s doc should say that `marks` runs under the step's exclusive latches on `P`, `L` and `R` and under the gate, so it must not block, wait or do I/O (§5.3). B-3's author should read it so.
- NIT: the card's "one `RootCollapsed`; one more and `Done`" in `sweep_collapses_a_one_child_root` reads as one collapse. The test asserts two, one per call, as Q5 rules. The test is right; only the card's wording is loose.
- NIT: the error table row for `sweep_step` lists `HeightBound` among the errors that mark the store. That is accurate to the code and wrong to §9.2: A-4b-B-F1.

## SPEC items for the spec batch

- **SF-8:** §10.4 step 2 should say that the rule runs under the step's exclusive latches and the gate, so §10.2's rule is computed without I/O, waits or locks (§5.3).
- **SF-9 (process, for card authors):** any card that builds a background store step should list §9.2 in its Work 0 STOP check. A-4b-B's card listed §5.6, §6.2, §6.3, §6.5, §10.4, §11 and §15.1, and its Work 4 ("every error ends through `fail_stop`") missed S-PI's height-bound exception (A-4b-B-F1).

- The card's SF-1 to SF-5 stand as written; A-4b's SF-6 and SF-7 are unaffected.

## Follow-ups

- **A-4b-B-F1 (src; before B-3 is cut, or folded into B-3's card).** §9.2 (card S-PI, draft 7.27; R-1-SPEC-F7) says: "A GC sweep step (§10.4) … whose descent would pin a page at depth `H + 1` stops before that pin with 53200 … it releases its latches, pins and the gate and ends without the mark", and the token keeps its resume position.
  - **Today** `sweep_step`'s `Op::run` sends every error through `Pool::fail_stop`, so a 53200 from `descend` in a leaf or cascade step poisons the store.
  - **Build** a no-mark end for a 53200 from the height bound raised before the operation's first mutation, in a sweep step only. The delete's re-descent is a write and still poisons. Touch `op.rs` (a run variant or an exemption), `sweep.rs` and `mod.rs`'s error table.
  - **Test:** a tree of `H + 1` levels under a lowered bound, as `t_height_bound` (c) sets it up. `sweep_step` answers `HeightBound`, `poison().class()` is `None`, a read of another tree succeeds, and `pos` is unchanged. Mutant HEIGHT-SKIP-POISONS on `sweep.rs`.
  - **Why it can wait:** §15.1 judges it at B-3 with the real sweep, and nothing calls `sweep_step` before B-3.
- **A-4b-B-F2 (tests-only, `tests/btree_space.rs`).** Image tests for the sweep's own removals after a flip, in the write-back store, as `sweep_collapse_after_flip_copies_the_root` builds its tree:
  - (a) a leaf root of five keys at ts 10 and 5, swept with `OldVersions { w: 10 }`;
  - (b) a root over a leaf of 34 cells and a leaf of ten keys' two versions, whose pack is `Full`, so `R`'s removals are its only mutation.

  Each records every page's epoch-1 cells, runs `s1_flip`, sweeps, runs `s1_checkpoint`, and asserts that `s2_tree_pages` holds the recorded cells. Mutant REMOVE-MARKS-NO-COPY (in `remove_marks`, `mutate(…)` becomes `page.page.mark_dirty(e)?` with `FirstMutation` kept). The gate's working form is `~/.cache/nv3-review/gate-A-4b-B/mut/gate_extra.rs`.
- **A-4b-B-F3 (tests-only, `tests/btree_space.rs`).** The traversal's and the rule interface's unpinned branches, each with its mutant:
  - **FENCE-SHALLOW** (the fence read from the shallowest page). Fixture: a height-4 tree whose End falls under a parent that is not the root's right-most child; leaf 6, the first under `D`, must be a pack's left page exactly once.
  - **AFTER-INCLUSIVE and FROM-EXCLUSIVE.** A recording `GcStep`: after `three_leaves`' first call, `L`'s list is empty; and with a root separator equal to leaf 6's first entry key, the step "from `f`" gives all 34 cells.
  - **CHECK-MARKS-DUP, CHECK-MARKS-PAST and a descending list.** Each is `Invalid` and removes nothing. Assert the answer before any read, because the store is then fail-stopped.
  - **NO-LEVEL-CHECK.** A token with cascade level 1 is `Invalid` before the gate.
  - **FINISH-SKIP-UNCOUNTED and JUNCTION-SKIP-UNCOUNTED.** A parent-overflow skip of an inner pack in `finish` and in the junction walk is counted in `Done { skips }`.
  - **JUNCTION-NO-QUARTER.** A junction walk that meets an inner `c` at or above `U/4` ends with `From(f)` and no pack.

  The gate's working forms of the first three are in `mut/gate_extra2.rs`.
- **A-4b-B-F4 (tests-only, `tests/btree_space.rs`).** The restart and re-descent gaps:
  - **LEAF-COLD-DEPTH-H.** `sweep_step_restarts_on_cold_page` (a) gains (b)'s pin hook: at leaf 2's first `Unpinned` after `RestartPinned`, its pins are 1. The gate's `gate_leaf_cold_pin_kept` kills the mutant.
  - **PU-COLD-DEPTH.** The same check for a `pack_under` whose neighbour is cold.
  - **NO-R-NO-MAPLEAF, NO-ALSO-DIRTY and COLLAPSE-PIN-ROOT-ONLY.** A cold MapLeaf at each of the sweep's three pin sites (a removal without `R`, a `Full` pack with marks, the collapse's child under a MapLeaf other than the root's). Each gives `Restart { cause: ColdPage(MapLeaf(i)), mutated: false }` and the same outcome.
  - **The delete loop's stop rules.** A re-descent whose pack does not merge ends the loop, even though the next level is under `U/4` (DELETE-MERGED-STICKY). A level-2 `X` at or above `U/4` is not packed (PU-NO-QUARTER). A first pack that redistributed runs no re-descent: one gated operation (DELETE-REDIST-CASCADES).
