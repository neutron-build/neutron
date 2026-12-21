Card: A-4b-B-F2
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: S (OWNER DECISION 2026-12-01 item (1): tests only, no src/ file in Touch)
Gate-model: zai-coding-plan/glm-5.4
Gate-session: T3 Code review sub-agent (GLM 5.4, zai-coding-plan/glm-5.4), session ses_d66632f5fffegMMgrIXXZzl51K, launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the gate of card A-4b-B-F2; it wrote neither the card nor any commit of the branch, and is not the orchestrator
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: 098d3b17ff4d5db04cfae7c024106fcae9819737
Mutants: each row on its own fresh `git archive 098d3b17 nucleus/v3 nucleus/v2 | tar -x -m` extract under `~/.cache/nv3-target/gate-A-4b-B-F2-mut/<ROW>/src`, fifteen files hashed against the commit's blobs, exact count-asserted edits (each diff kept), a target of the row's own copied from CONTROL's with nucleus-store's artifacts removed, nucleus-store compiled in every row's build log, one row at a time with CARGO_BUILD_JOBS=4, each named test by `--exact` and then the named binaries whole, libtest's whole output kept | CONTROL -> the three pass (btree_space 13 passed, btree_delete 20 passed) | G1-REMOVE-MARKS-NO-COPY -> sweep_removal_after_flip_copies_the_leaf_root, at A8 (`tests/btree_space.rs:2415`): "image 1 maps the pages of the tree before the flip", left [], right [1]; sweep_removal_after_flip_copies_the_right_leaf, at B9 (`:2524`): the same message, left [1, 3], right [1, 2, 3] | REMOVE-MARKS-COPY-AFTER-CHANGE -> the leaf_root test, at A9 (`:2421`): "image 1's page 1 holds its cells of epoch 1", left a Leaf of 5 cells, right of 10; the right_leaf test, at B10 (`:2530`): "image 1's page 2 holds its cells of epoch 1", left a Leaf of 10 cells, right of 20 | S1-REDIST-L-NO-COPY -> left_case_redistribute_after_flip_copy, at L8 (`tests/btree_delete.rs:2369`): "the left case", left [2, 3], right [1, 2, 3] | REDIST-L-COPY-AFTER-CHANGE -> the same test, at L9 (`:2375`): "the left case: image 1's page 1 holds its cells of epoch 1", left a Leaf of 34 cells, right of 30 | card's suggested REDIST-P-NO-COPY (the left case) -> left_case_redistribute_after_flip_copy at L8 (`:2369`): left [1, 2], right [1, 2, 3]; plain_delete_and_redistribute_after_flip_copy (`:1892`) also, with the same values | gate's own O1-REDIST-R-NO-COPY (the left case) -> equivalent there: left_case_redistribute_after_flip_copy passes, because `R`'s copy is the removal's own `mutate` (`src/btree/delete.rs:480`, from `pack::step`'s closure at `:311`), made before `apply` reaches `:601`, where `write_guard` then finds content epoch `e`, copies nothing and fires nothing, the state `mark_dirty(e)` alone leaves; the edit is live: btree_delete 19 passed, 1 failed, plain_delete_and_redistribute_after_flip_copy (`:1892`), left [1, 3], the right case, where `:601` is `R`'s first mutation (verdict A-4b-F1's G1) | gate's own O2-REMOVE-MARKS-FIRST-PAGE-ONLY (`remove_marks` sends only an operation's first page through `mutate`; a later page is `mark_dirty(e)` alone) -> UNCAUGHT (A-4b-B-F2-F1): the two sweep tests pass, btree_space 13 passed, btree_delete 20 passed, and the crate's whole suite (51 result lines, 544 passed); the gate's probe of a sweep step that removes from both `L` and `R`, `gate_sweep_second_marked_page_after_flip_copy`, passes on the correct build (X1) and fails under the mutant at its mapped set, left [1, 3], right [1, 2, 3] (X2) | gate's own O3-REDIST-P-COPY-AFTER-CHANGE (the left case; `P`'s separator is replaced before its `mutate_at`) -> left_case_redistribute_after_flip_copy at L9 (`:2375`): "the left case: image 1's page 3 holds its cells of epoch 1", left Inner([(1, [2, 5])], 2), right Inner([(1, [2])], 2) | gate's own O4-REMOVE-COPY-AFTER-CHANGE (the left case; `remove` runs `leaf_remove` before `mutate`) -> the same test at L9 (`:2375`): "the left case: image 1's page 2 holds its cells of epoch 1", left a Leaf of 9 cells, right of 10 | X3, X4 (the probe under the card's G1 and REMOVE-MARKS-COPY-AFTER-CHANGE) -> left [3]; image 1's page 1 with 34 cells against 35, its page 2 with 10 against 20 | S1W, LCW (S1 and REDIST-L-COPY-AFTER-CHANGE against btree_space whole) -> 13 passed under each | UNCAUGHT row: O2-REMOVE-MARKS-FIRST-PAGE-ONLY (the two binaries and the crate)
Followups: A-4b-B-F2-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `098d3b17ff4d5db04cfae7c024106fcae9819737`. Gate-tier S by the owner's decision of 2026-12-01 item (1): a tests-only card, no file under `src/` in its Touch list. GATE-PROMPT steps 1 to 7 at tier R depth, the card's risk tier. The card read is `cards/A-4b-B-F2.local.md` at sha256 `9d3d5355fdc16ea9d1b6e64060ed81393b82061cadd3772d458cd2fb0c42be84`, with the orchestrator's rulings Q1 to Q6.

- **The diff is Work 1 and Work 2 and nothing else.** Two files, +299/−2, one commit on the Base. With Work 1's two doc edits applied, each Base file is a byte-for-byte prefix of the tip's. What follows in each is one blank line, the card's comment line and its tests. So every existing test, helper and other doc line is unchanged. `btree_space` goes from 11 to 13 tests and `btree_delete` from 19 to 20. Nothing under `src/`, no manifest, no import.
- **Each test asserts its table with the table's values, and no assertion is weaker than its row.** A1 to A10, B1 to B11 and L1 to L10 are each in the diff. `left_case_redistribute_after_flip_copy` is the A-4b-F1 gate's probe plus the L7 assertion and nothing else.
- **Every mutant the card names is caught at the step it names, with the values it names**, and the suggested row too. The control passes.
- **One gap, which is no defect of the work: the sweep's removal from an operation's second page.** The gate's own O2 makes `remove_marks` copy only an operation's first page. It survives the crate's suite, 544 tests, because each sweep image test removes marks from one page per operation, the operation's first. A gate-only probe of a step that removes from both `L` and `R` passes on the correct build and fails under the mutant. The code is right; the pin is missing. That is follow-up A-4b-B-F2-F1.
- **No DEFECT.** Three NITs, none a follow-up card.

## 1. Gate run (GATE-PROMPT step 1)

- The scaffold's `fresh-gate.sh` and `git-env.sh` came out through the shallow `--no-local` clone with hooks off. The printed scaffold id was `ca9c15ff3fad55e85396b77c2a93976db8b0467e`, the Base itself. No `EXTRACT FAILED`. The two blobs, `f49146794eda…` and `d620474d89cd…`, equal verdict A-4b-F1's.
- The run started as soon as the inputs were read and before the diff was reviewed, under `systemd-run --user --scope --quiet -p CPUWeight=10000`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4b-B-F2` and `CARGO_BUILD_JOBS=4`, with no other cargo job beside it, from `~/Workspace/neutron-v3`, on the full id. It ran from 10:19:39 to 10:38:02.
- `fresh-gate:` lines:
  - `fresh-gate: commit 098d3b17ff4d5db04cfae7c024106fcae9819737`
  - `fresh-gate: base ca9c15ff3fad55e85396b77c2a93976db8b0467e`
  - `fresh-gate: checks passed (5204 files hashed in 1.56 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
- Steps: test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`.
- The test step ran the workspace whole. Its 115 `test result:` lines: 1355 passed, 0 failed, 1 ignored, no line that is not `ok`. The log runs with `-q` and names no binary. `btree_space` is the 13-test block that ran in 0.10 s (log line 359) and `btree_delete` the 20-test block that ran in 8.24 s (line 314), each found by its count and by the time the gate's own runs give.
- Literal last line: `GATE EXIT=0`. Script exit 0. Stderr is empty, 0 bytes. No known load row and no flake.
- The worker's worktree was at the expected tip and clean, and nothing was built or edited in it. The scaffold extract was removed afterwards.

## 2. Scope and Acceptance

- `git diff nucleus/v3-scaffold...HEAD --stat`: `tests/btree_delete.rs` (+95/−1) and `tests/btree_space.rs` (+204/−1). Both are in the Touch list, and nothing protected is touched.
- **Acceptance lines 2, 3 and 5 to 8, verbatim, each as `/bin/sh -c` runs it**, each rc 0. Lines 5, 7 and 8 from the root of a fresh `--no-local` clone of the card branch, with a local ref `nucleus/v3-scaffold` at `ca9c15ff`; lines 2, 3 and 6 in the CONTROL extract of the commit, with the gate's own target.
  - Line 2: `test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.10s`, then `test result: ok. 20 passed; … finished in 8.18s`.
  - Line 3: `test result: ok. 2 passed; …; 11 filtered out; finished in 0.01s`, then `test result: ok. 1 passed; …; 19 filtered out; finished in 0.02s`.
  - Line 5: `ok: nothing under src/ changed; timing words in the added lines: none`.
  - Line 6: `ok: lint and format`.
  - Line 7: `ok: three top-level tests by name; the binaries hold 13 and 20 tests; no gate text is left; the two module doc lines are in`.
  - Line 8: `scope: ok`.
- Line 1 is the fresh gate's (§1), and line 9 is the fresh gate. Line 4 is the worker's evidence. The gate's own mutant run (§4) applies the same four edits by its own script and does not use the card's.
- No Acceptance line is weak under the interim rule: lines 2 and 3 take cargo's stdout and check an exact passed count, and line 4's script judges libtest's summary by exact counts and the failing test's name. The script line 4's `printf` writes is byte-identical to the worker's `a4bbf2-mut/mut.py` (sha256 `28f86e3d…ec91`), and its four edits are the texts §4 applies.
- Step 5 does not apply: the card is Class impl and holds no measurement. The three tests take 0.03 s together in line 3's run.
- Independently of the lines, the 299 added lines hold no timing or environment word, no `unsafe`, `allow` or TODO, and no thread. The three `with_hook(steer.hook())` are the file's recording `Steer`, armed with no pause. Each new test is a top-level `#[test]`. The two sweep tests return `Result<(), StoreError>` and hold no `unwrap`, `expect` or `panic!`; each of the left-case test's 17 `unwrap()`s is inside its `#[test]` fn.

## 3. Correctness: the three tests against the card

- **The page each test judges, and its first mutation in the new epoch.** Read on the code, then measured in §4: under the no-copy mutant the image lacks exactly this page.
  - `sweep_removal_after_flip_copies_the_leaf_root` judges page 1. Its first mutation after the flip is `remove_marks`'s `mutate` (`src/btree/sweep.rs:813`) on the no-`R` path (`:360`). Before it, `leaf_step` has only descended (`:252`), read the page's bytes (`:296`) and pinned its MapLeaf (`:357`).
  - `sweep_removal_after_flip_copies_the_right_leaf` judges page 2, `R`. Its first mutation is the same `mutate`, from `pack::step`'s closure (`src/btree/sweep.rs:427`). The closure is `pack::step`'s step 4, before `apply`, and `apply` does nothing for `Full`. `L` has no mark, so the closure's first call returns at once (`:805–807`), and pages 1 and 3 are never mutated in epoch 2.
  - `left_case_redistribute_after_flip_copy` judges page 1, `L`. The affected leaf is the root's right child, so `latch_neighbour` takes the left case (`src/btree/delete.rs:606–651`), the path becomes `[P, L, R]`, and the closure's `remove` runs on `R` (`:311`, its `mutate` at `:480`). `L`'s first mutation is then `apply`'s `mutate_at(op, events, e, sides.l)` (`src/btree/pack.rs:597`). `R`'s is the removal's and `P`'s is `:605`.
- **The precondition and the kills.** A3, B3 and L3 pin each page, latch it shared, assert `g.is_dirty() && g.content_epoch() == 1`, release it, and record its cells. A page clean at the flip would reach image 1 through its durable slot, and a lost copy would show nowhere. A8, B9 and L8 compare the mapped set with a literal: `[1]`, `[1, 2, 3]` and `[1, 2, 3]`. That is the card's "as a literal", and it is stronger than the gate helper's `recorded.keys()`. A9, B10 and L9 then compare each mapped page's cells with its record. `s2_tree_pages` reads image 1 through `WbFile::peek` and never the pool.
- **Each test judges what it is named for.**
  - Under the two sweep mutants `btree_delete` holds 20 passed where it ran (G1, O2).
  - Under the pack mutants S1 and REDIST-L-COPY-AFTER-CHANGE `btree_space` holds 13 passed.
  - Under each no-copy mutant the image lacks exactly the judged page: `[]`, `[1, 3]` and `[2, 3]`.
  - Under each copy-after-change mutant every page is mapped and only the judged page's cells differ: 5 against 10, 10 against 20 and 34 against 30.
- **The left case pins all three pages, on both sides.** Of the gate's own rows: `P` with no copy is caught at L8 (`[1, 2]`), `P` copied after its change at L9 (its separator `[2, 5]` for `[2]`), and `R` copied after the removal at L9 (a Leaf of 9 cells for 10). `R` with no copy is equivalent there (§4).
- **The rows marked "Added"** (A6, A7's keys, B5 to B8, L7), which no gate had run, all hold on the correct build:
  - the leaf root: `Swept::Done { skips: 0 }` and `[[]]`;
  - the right leaf: three calls, the `Full` pack and two empty ones, `Done { skips: 0 }`, the ten newest keys, `L` untouched, and `(34, 5)`.
- **Docs.** The three doc comments quote S-STORE `:370`, `:371`, `:440`, `:450`, `:762` and `:1111` verbatim. That was checked against the spec at the Base, sha256 `0101639d…`, draft 7.28. Each states its kills with the values §4 measures. The two module doc edits are Work 1.1 and 1.2 exactly.
- **The worker's judgment calls, ruled on. All five hold.**
  1. *The `panic!` arms.* The A-4b-B gate's record ends each sweep test's cell check with `Cells::Inner(..) => panic!(..)`, and the card's Limit 3 forbids `panic!` in those two tests. The card says its steps are normative and its records a starting text, so the worker's `leaf_of(&cells, what)?` is the faithful reading. It is the file's own helper, and it keeps the check that the page is a Leaf.
  2. *`recorded[&1]`.* B8's "`recorded[1]`" as Rust writes it, since `BTreeMap`'s `Index` takes `&Q`.
  3. *The messages.* The card fixes none for the added rows. The worker's are true, and they take the neighbours' forms: `sweep_passes_an_empty_leaf`'s `"{calls:?}"` and "the root has two children", and `sweep_collapse_after_flip_copies_the_root`'s "image 1's page {x} holds its cells of epoch 1" and "the store is unmarked". The helper's "GATE:" prefix is gone, as line 7 requires. No expected value changed.
  4. *The placement of A10 and B11.* They sit after the image assertions, in the order of the table's rows and of the neighbour (`tests/btree_space.rs:1347–1348`). A kill at A8, A9, B9 or B10 comes first, so it is not masked.
  5. *rustfmt's re-layout* of B6's literal onto one line is the formatter's own layout. The value is unchanged.

## 4. Mutation evidence (GATE-PROMPT step 4)

The method is in the `Mutants:` line. Sixteen rows on fresh extracts of the commit, seventeen in all since X2 ran twice (below), CONTROL first, from 10:38:16 to 10:55:50. O2's run of the crate took 10:40:45 to 10:51:14.

| Row | The edit | Caught at |
|---|---|---|
| CONTROL | none | the three named pass; `btree_space` 13 passed, `btree_delete` 20 passed |
| G1-REMOVE-MARKS-NO-COPY (card 1) | `remove_marks`: `mutate` is `mark_dirty`, `FirstMutation` kept | leaf_root, A8 (`tests/btree_space.rs:2415`): left [], right [1]. right_leaf, B9 (`:2524`): left [1, 3], right [1, 2, 3] |
| REMOVE-MARKS-COPY-AFTER-CHANGE (card 2) | `mutate` moves after the removal loop | leaf_root, A9 (`:2421`): page 1, a Leaf of 5 cells for 10. right_leaf, B10 (`:2530`): page 2, 10 for 20 |
| S1-REDIST-L-NO-COPY (card 3) | `apply`: `L`'s `mutate_at` is `mark_dirty` | left_case, L8 (`tests/btree_delete.rs:2369`): left [2, 3], right [1, 2, 3] |
| REDIST-L-COPY-AFTER-CHANGE (card 4) | `L` is rebuilt before its `mutate_at` | left_case, L9 (`:2375`): page 1, a Leaf of 34 cells for 30 |
| REDIST-P-NO-COPY, left case (the card's suggested row) | `apply`: `P`'s `mutate_at` is `mark_dirty` | left_case, L8 (`:2369`): left [1, 2], right [1, 2, 3]. `plain_delete_and_redistribute_after_flip_copy` (`:1892`) also, with the same values |
| O1-REDIST-R-NO-COPY, left case (own) | `apply`: `R`'s `mutate_at` is `mark_dirty` | **equivalent.** left_case passes. The binary: 19 passed, 1 failed, `plain_delete_…` (`:1892`), left [1, 3] |
| O2-REMOVE-MARKS-FIRST-PAGE-ONLY (own) | `remove_marks`: `mutate` only when the operation has not mutated, else `mark_dirty` | **UNCAUGHT.** Both sweep tests pass, both binaries pass (13, 20), and the crate's suite passes (544) |
| O3-REDIST-P-COPY-AFTER-CHANGE, left case (own) | `P`'s separator is replaced before its `mutate_at` | left_case, L9 (`:2375`): page 3, `Inner([(1, [2, 5])], 2)` for `Inner([(1, [2])], 2)` |
| O4-REMOVE-COPY-AFTER-CHANGE, left case (own) | `remove`: `leaf_remove` before `mutate` | left_case, L9 (`:2375`): page 2, a Leaf of 9 cells for 10 |
| S1W, LCW (probes) | S1 and REDIST-L-COPY-AFTER-CHANGE, `btree_space` whole | 13 passed under each |
| X1 (the probe, on the control) | a sweep step that removes from both `L` and `R` | passes: image 1 maps `[1, 2, 3]` |
| X2 (the probe, under O2) | the same | fails at its mapped set: left [1, 3], right [1, 2, 3] |
| X3, X4 (the probe) | under the card's G1, and under REMOVE-MARKS-COPY-AFTER-CHANGE | left [3]; page 1 with 34 cells for 35 (its page 2 with 10 for 20) |

- **O1, why it is equivalent in the left case.** The removal has already sent `R` through `mutate`, which copied it and marked it at epoch 2. When `apply` reaches `:601`, `write_guard` finds content epoch `e`: it copies nothing, fires nothing, and marks the page dirty at `e`, which it already is. That is what the mutant's `mark_dirty(e)` does. So the left-case test's pass is the right answer, not a miss. The same mutant is caught one case over, in the right case, where `:601` is `R`'s first mutation.
- **O2, the gap.** Each sweep image test removes marks from one page per operation, and that page is the operation's first mutation:
  - the leaf root: the no-`R` path's one call;
  - the right leaf: the closure's second call, its first returning at once because `L` has no mark.

  So no merged test tells `mutate`'s copy from an operation-level flag. The gate's probe is a leaf step with a mark in `L` too, under a `Full` pack. On the correct build image 1 maps `[1, 2, 3]`: page 1 its 35 recorded cells, page 2 its 20, page 3 the root. Under O2 it maps `[1, 3]`, since `L`'s removal, the operation's first page, is copied and `R`'s is not.
- **Two slips of the gate's own runner, and nothing rests on either.**
  - With `--nocapture` libtest prints a panic inline, in no `---- stdout ----` block, so the runner labelled the first X2 run `NEITHER`. That run failed as the re-run does. Its output is kept apart in `mut/X2-O2-WITH-PROBE.run1-nocapture-label/`.
  - The runner's crate summary read the wrong group of the `test result:` line, so O2's row ended before its summary was written. The row is summarized from its own logs, and `06-mut-panics.txt` counts the crate's lines again.
- **No mutant was applied in a git worktree.** Each lived in its own extract under `~/.cache/nv3-target/gate-A-4b-B-F2-mut/`, since removed. The worker's worktree is clean at `098d3b17`.

## 5. Findings

No DEFECT.

- **GAP-1, the sweep's removal from an operation's second page after a flip (the data-loss line; follow-up A-4b-B-F2-F1).** `pack::step`'s closure removes from `L` and then from `R` (`src/btree/sweep.rs:426–427`), each through `remove_marks`, as it must. Under a rule that marks older versions, a leaf step with marks on both pages would be the ordinary case (an inference, not measured). The committed tests build one marked page per operation, so none reads an image where `R`'s removal is the operation's second page. Under O2 that page is dirty in epoch 2 with no copy, and image 1 loses its epoch-1 content. The code is right; the pin is missing. This is outside the card's tables, whose follow-up names (a) and (b), so it is no defect of the card or of the work.
- **NIT-1 (the card).** The A-4b-B gate's record, which Work 2.1 quotes verbatim as the starting text, holds a `panic!` in each test, against the card's own Limit 3. The worker read it right (§3).
- **NIT-2 (a sentence of `sweep_removal_after_flip_copies_the_right_leaf`'s doc, `tests/btree_space.rs:2449–2450`).** It reads "the first packs `(1, 2)` and answers `Full`". The call answers `Step`; its `PackReady`'s outcome is `Full`. Two clauses later "answers" is the call's own, `Done { skips: 0 }`. Wording only.
- **NIT-3 (hardening a later card that edits this file may take).**
  - `left_case_redistribute_after_flip_copy`'s two image messages are the probe's: "the left case" and "the left case: image 1's page {x} holds its cells of epoch 1". The first names neither what is compared nor which side is short, where the two sweep tests say "image 1 maps the pages of the tree before the flip".
  - That test asserts no `pool.poison().class()`. The card's table has no such row for it (L10 is the leak check alone), while the two sweep tests assert the store is unmarked.

## 6. The worker's RESULT, checked

- Lines 1 to 8 pass, as the runner's log says. The gate's own runs reproduce lines 2, 3, 5, 6, 7 and 8, and the fresh gate's test step ran the workspace whole.
- The four mutants each fail the test named for them, at the steps and with the values the worker read from the code (A8, A9, B9, B10, L8, L9). All are observed here.
- The worker's judgment calls hold (§3). No expected value of a table was changed.
- The RESULT's own note holds: its S1 line transcribes "0 ignored;" twice, and libtest printed it once.
- The RESULT's anomalies are the orchestrator's, and nothing here touches them.
  - The `packed-refs.lock` message came from the runner's read-only common directory after the commit was written. The commit's parent is the Base and its tree is clean.
  - `a4bbf2-mut/` (849 MB, with the worker's `diag-target`) is under the card's target.

## 7. Carried to later cards (not follow-ups of this verdict)

- **The merge needs a QUEUE row for A-4b-B-F2-F1 first.** `check_merge` refuses a MERGE-WITH-FOLLOWUPS verdict whose follow-up is not a QUEUE entry. The gate's dry run after its verdict commit says so (`09-check-merge-dryrun.out`); the QUEUE and the cards are not the gate's to edit.
- A-4b-F1-F2, A-4b-B-F3 and A-4b-B-F4 add to these two files and rebase on this card's lines, as the card's Notes say. A-4b-F3 adds its hook to the left case this card builds.
- The later cards that edit `src/btree/sweep.rs`, `pack.rs` or `delete.rs` move the old texts of rows 1 to 4, which line 4's script counts. Work 0 (c) re-binds them.

## Follow-ups

- **A-4b-B-F2-F1** (tests-only: `crates/nucleus-store/tests/btree_space.rs`; Gate: P, tier S by OWNER DECISION 2026-12-01 item (1); the data-loss line). *The sweep's removal from an operation's second page after a flip.*
  - **The gap.** Mutant REMOVE-MARKS-FIRST-PAGE-ONLY (`src/btree/sweep.rs:813`, `mutate(mutated, events, &mut page.page, e)?;` becomes `if *mutated { page.page.mark_dirty(e)?; } else { mutate(mutated, events, &mut page.page, e)?; }`) survives the crate's suite, 544 tests. In a leaf step with marks on both pages, `L`'s removal is the operation's first mutation and `R`'s its second page. Under the mutant `R` is dirty in the new epoch with no copy, and image 1 loses `R`'s epoch-1 content.
  - **Work.** A third sweep image test in `sweep_removal_after_flip_copies_the_right_leaf`'s form, on `wb_store()`:
    - the tree: a root (3) over `L` (1), a leaf of 35 cells of cost 100, and `R` (2), `versions_leaf(0x02, 10)`, with `sep(0x02)` between them. `L`'s cells are `cell_ts(&[0x01, 0], 10, 100)?`, then `cell_ts(&[0x01, 0], 5, 100)?`, then `cell(&[0x01, byte(j)?], 100)?` for `j` in `1..34`;
    - what the sweep marks: `OldVersions { w: 10 }` marks `L`'s slot 1 and `R`'s ten slots;
    - the record loop, then `s1_flip` answering 2;
    - the sweep: three calls, whose packs are `[PackReady { parent: 3, left: 1, right: 2, outcome: Full }]`, `[]` and `[]`. The third answers `Done { skips: 0 }`. The plan is `Full` because `L`'s copy, 3400, and `R`'s, 1000, are past 3444 together, and 3500 is past it alone;
    - then `s1_checkpoint` and `s2_tree_pages`: image 1 maps `[1, 2, 3]`. Page 1 holds its 35 recorded cells, page 2 its 20, and page 3 is `Inner([(1, [0x02])], 2)`;
    - `leak_check_wb` holds.
  - **Done when.**
    - REMOVE-MARKS-FIRST-PAGE-ONLY fails the test at its mapped set: left `[1, 3]`, right `[1, 2, 3]`.
    - G1-REMOVE-MARKS-NO-COPY fails it with `[3]`.
    - REMOVE-MARKS-COPY-AFTER-CHANGE fails it at its content: page 1 with 34 cells against 35.
    - The correct build passes.
    - The gate measured each. Its probe is `PROBES` in `~/.cache/nv3-review/gate-A-4b-B-F2/tools/mutants.py`, and its runs are X1 to X4 under `~/.cache/nv3-review/gate-A-4b-B-F2/mut/`.
  - **Counts.** `btree_space` holds 14 tests.

Evidence, `~/.cache/nv3-review/gate-A-4b-B-F2/`:

- `gate.stdout` and `gate.stderr`, the fresh gate's output, with `03-gate-summary.txt`;
- `01-diff.patch` and `02-structure.txt`, the diff and its structural checks; `03-text/`, each record against its test;
- `04-mut-run.out`, `05-mut-compiled.txt` and `06-mut-panics.txt`, the mutant run, and `mut/`, each row's diff, build log, run logs and summary;
- `acc/`, Acceptance lines 2, 3 and 5 to 8 as run;
- `09-check-merge-dryrun.out`, `check_merge` on the branch after the verdict commit;
- `tools/`, the gate's scripts.
