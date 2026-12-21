Card: A-4b-F1
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: S (OWNER DECISION 2026-12-01 item (1): tests only, no src/ file in Touch)
Gate-model: zai-coding-plan/glm-5.4
Gate-session: T3 Code review sub-agent (GLM 5.4, zai-coding-plan/glm-5.4), session ses_d6769103dffehfgPV4LzW1Aj1O, launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the gate of card A-4b-F1; it wrote neither the card nor any commit of the branch, and is not the orchestrator
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: e70057bbe219d50a8af8dbdb068df6bfefa13f86
Mutants: each row on its own fresh `git archive e70057bb nucleus/v3 nucleus/v2 | tar -x -m` extract under `~/.cache/nv3-target/gate-A-4b-F1-mut/<ROW>/src`, seven files hashed against the commit's blobs, exact count-asserted edits (each diff kept), a target of the row's own copied from CONTROL's with nucleus-store's artifacts removed, nucleus-store compiled in every row's build log, one row at a time with CARGO_BUILD_JOBS=4, each named test by `--exact` and then `btree_delete` whole, libtest's whole output kept | CONTROL -> 19 passed | G1-REDIST-R-NO-COPY -> plain_delete_and_redistribute_after_flip_copy, at I7 (`tests/btree_delete.rs:1890`): "assertion `left == right` failed: (10, 30)", left [1, 3], right [1, 2, 3] | G2-REMOVE-NO-COPY -> the same test, at I7: "(20, 20)", left [2, 3], right [1, 2, 3] | G4-INNER-FIT-INDEX -> row_i_pack_inner_unequal_separators, at S7 (`:2007`): "row A", left Redistributed { moved: 10 }, right Redistributed { moved: 1 } | G6-DUE-LE -> delete_is_due_below_the_quarter_not_at_it, at D6 (`:2167`): "tail 113: no pack; the parent held", left [(Some(PackReady { parent: 3, left: 1, right: 2, outcome: Merged }), 1), (None, 1)], right [(None, 1)] | G7-SAFE-LE -> delete_keeps_the_parent_below_the_quarter_not_at_it, at E5 (`:2263`): "tail 26: the parent is released: L before less Q is not under U/4", left [(None, 1)], right [(None, 0)] | card's suggested S2-REDIST-P-NO-COPY -> plain_delete_and_redistribute_after_flip_copy at I7: "(10, 30)", left [1, 2], right [1, 2, 3] | card's suggested S3-DUE-LT-ONE (due at `used + 1 < U/4`) -> delete_is_due_below_the_quarter_not_at_it at D6 (`:2144`): "tail 112: the pack with R, then the removal, the parent held", left [(None, 1)], right [(Some(PackReady { parent: 3, left: 1, right: 2, outcome: Merged }), 1), (None, 1)] | card's suggested S4-SAFE-LT-ONE (keeps_parent at `used − Q + 1 < U/4`) -> delete_keeps_the_parent_below_the_quarter_not_at_it at E5 (`:2261`): "tail 25: the parent is kept", left [(None, 0)], right [(None, 1)] | card's suggested S1-REDIST-L-NO-COPY -> UNCAUGHT (A-4b-F1-F1): the named test passes, `btree_delete` holds 19 passed and so does `cargo test -p nucleus-store` (50 result lines, 530 passed); in the right case, the only case the test builds, the removal's own `mutate` (`src/btree/delete.rs:278`) is L's first mutation in epoch 2, so `apply`'s (`src/btree/pack.rs:597`) has no copy left to make; live in the left case, where `:597` is the left neighbour's first mutation: the gate's probe X4 fails at its I7 with left [2, 3], right [1, 2, 3], and passes on the correct build (X3) | gate's own O1-REMOVE-COPY-AFTER-CHANGE (`remove` runs `leaf_remove` before `mutate`) -> plain_delete_and_redistribute_after_flip_copy at I8 (`:1896`): "(20, 20): image 1's page 1 holds its cells of epoch 1", left a Leaf of 19 cells, right of 20; free_after_flip_copies_the_page (`:996`) also | gate's own O2-REDIST-R-COPY-AFTER-CHANGE (R is rebuilt before its `mutate_at`) -> the same test at I8: "(10, 30): image 1's page 2 holds its cells of epoch 1", left a Leaf of 5 cells, right of 30 | gate's own O3-REDIST-P-COPY-AFTER-CHANGE (P's separator is replaced before its `mutate_at`) -> the same test at I8: "(10, 30): image 1's page 3 holds its cells of epoch 1", left Inner([(1, [2, 25])], 2), right Inner([(1, [2])], 2) | gate's own O4-RISER-OFF-BY-ONE (the riser is R's cell `k`) -> row_i_pack_inner_unequal_separators at S8 (`:2012`): "row A: L after the redistribute"; pack_skip_changes_nothing (`:872`) and row_i_pack_inner (`:573`) also | gate's own O5-FIT-GE (the inner fit stops at `acc >= budget`, `src/btree/pack.rs:447`) -> UNCAUGHT (A-4b-F1-F2): row_i_pack_inner_unequal_separators passes, `btree_delete` holds 19 passed and so does `cargo test -p nucleus-store` (530 passed); the mutant differs from the code only where a sum is exactly F_PACK·U, 3444, and the rows' sums are 3150, 3180, 3464 and 3494 | gate's own O6-LEAF-MERGE-LT, O7-LEAF-FIT-GE and O8-INNER-MERGE-LT (the other three comparisons against the budget in `make`: `<` for `<=` at `src/btree/pack.rs:335` and `:419`, `>=` for `>` at `:357`; probes of the binary whole) -> UNCAUGHT by `btree_delete`, 19 passed under each; the crate not run under them | UNCAUGHT rows: S1-REDIST-L-NO-COPY (the binary and the crate), O5-FIT-GE (the binary and the crate), O6-LEAF-MERGE-LT, O7-LEAF-FIT-GE, O8-INNER-MERGE-LT (`btree_delete`)
Followups: A-4b-F1-F1, A-4b-F1-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `e70057bbe219d50a8af8dbdb068df6bfefa13f86`. Gate-tier S by the owner's decision of 2026-12-01 item (1): a tests-only card, no file under `src/` in its Touch list. GATE-PROMPT steps 1 to 7 at tier R depth, the card's risk tier. The card read is `cards/A-4b-F1.local.md` at sha256 `cbe34a3577b68887998949c363c68cd56d9b2703a33b8e874f2b8e54370d7532`, with the orchestrator's rulings OP-1 to OP-7.

- **The diff is Work 1, Work 2 and Work 3 and nothing else.** One file, +519/−2, one commit on the Base. With Work 1.1's six lines for one and Work 1.2's one line applied, the Base's file is a byte-for-byte prefix of the tip's; what follows is one block of 512 lines. So every existing test, helper and doc line is unchanged, NIT-1's one message line excepted. `btree_delete` goes from 15 to 19 tests. Nothing under `src/`, no manifest, no import.
- **Each new test asserts its table with the table's values.** I1 to I9, S1 to S12, D1 to D10 and E1 to E9 are each in the diff, and no assertion is weaker than its row.
- **Every binding mutant is caught at the step the card names**, and three of the card's four suggested rows too. The control passes.
- **One gap, which is not a defect of the work: a redistribute's `L`.** The card's suggested row S1-REDIST-L-NO-COPY says the image test must fail at I7 with `[2, 3]`. Measured, the test passes under it, and so does the crate's whole suite, 530 tests. In the right case, the only case the test builds, the removal's own `mutate` (`src/btree/delete.rs:278`) is `L`'s first mutation in epoch 2, so `apply`'s `mutate_at(…, sides.l)` (`src/btree/pack.rs:597`) has no copy left to skip. The mutant is live in the delete's left case, where `:597` is the left neighbour's first mutation: a gate-only probe of that case passes on the correct build and fails under the mutant with `[2, 3]`. That is follow-up A-4b-F1-F1.
- **A second gap outside the card's tables: the pack budget's own edge.** `make` compares against `F_PACK·U` four times (`src/btree/pack.rs:335`, `:357`, `:419`, `:447`), and no fixture puts a pack's sum at exactly 3444, so none of the four bounds is pinned: the gate's O5 survives the crate's whole suite at `:447`, and O6 to O8 survive `btree_delete` at the other three. That is A-4b-F1-F2.
- **No DEFECT.** Three NITs, none a follow-up card.

## 1. Gate run (GATE-PROMPT step 1)

- The scaffold's `fresh-gate.sh` and `git-env.sh` came out through the shallow `--no-local` clone with hooks off. The printed scaffold id was `8d89a98083d5ada90e72d568a8b04fec8e1e089b`, the Base itself. No `EXTRACT FAILED`. The two blobs, `f49146794eda…` and `d620474d89cd…`, equal the main checkout's committed ones.
- The run started as soon as the inputs were read and before the diff was reviewed, under `systemd-run --user --scope --quiet -p CPUWeight=10000`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4b-F1` and `CARGO_BUILD_JOBS=4`, with no other cargo job beside it, from `~/Workspace/neutron-v3`, on the full id. It ran from 05:34:04 to 06:11:00.
- `fresh-gate:` lines:
  - `fresh-gate: commit e70057bbe219d50a8af8dbdb068df6bfefa13f86`
  - `fresh-gate: base 8d89a98083d5ada90e72d568a8b04fec8e1e089b`
  - `fresh-gate: checks passed (5200 files hashed in 1.55 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
- Steps: test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`.
- The test step ran the workspace whole. Its 114 `test result:` lines: 1341 passed, 0 failed, 1 ignored, no line that is not `ok`. The log runs with `-q` and names no binary. `btree_delete` is the 19-test block that ran in 25.19 s under load; the other 19-test block holds the poison tests.
- Literal last line: `GATE EXIT=0`. Script exit 0. Stderr is empty, 0 bytes. No known load row and no flake.
- The worker's worktree was at the expected tip and clean, and nothing was built or edited in it. The scaffold extract was removed afterwards.

## 2. Scope and Acceptance

- `git diff nucleus/v3-scaffold...HEAD --stat`: `tests/btree_delete.rs` (+519/−2). It is in the Touch list, and nothing protected is touched.
- **Acceptance lines 2, 3 and 5 to 8, verbatim, each as `/bin/sh -c` runs it**, each rc 0. Lines 5, 7 and 8 from the root of a fresh `--no-local` clone of the card branch, with a local ref `nucleus/v3-scaffold` at `8d89a980`; lines 2, 3 and 6 in a fresh extract of the commit, with the gate's own target.
  - Line 2: `test result: ok. 19 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 8.19s`.
  - Line 3: `test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 15 filtered out; finished in 0.09s`.
  - Line 5: `ok: nothing under src/ changed; timing words in the added lines: none`.
  - Line 6: `ok: lint and format`.
  - Line 7: `ok: four top-level tests by name and three helpers; the binary holds 19 tests; no gate probe is left; the module doc's Mutants line and verdict A-4b's NIT-1 are in`.
  - Line 8: `scope: ok`.
- Line 1 is the fresh gate's (§1), and line 9 is the fresh gate. Line 4 is the worker's evidence. The gate's own mutant run (§4) applies the same five edits by its own script and does not use the card's.
- No Acceptance line is weak under the interim rule: lines 2 and 3 take cargo's stdout and check an exact passed count, and line 4's script judges libtest's summary by exact counts and the failing test's name. The card's code block and the text line 4's `printf` writes are one text (sha256 `b1693af7…616b2`).
- Step 5 does not apply: the card is Class impl and holds no measurement. The four tests take 0.09 s together in line 3's run.
- Independently of the lines, the 519 added lines hold no timing or environment word, no `unsafe`, `allow` or TODO, no thread and no pool hook, and no read of the environment. The three helpers hold no `unwrap`, `expect` or `panic!`. Each `unwrap` and `panic!` is inside a `#[test]` fn, and each new test is a top-level `#[test]`.

## 3. Correctness: the four tests against the card and the follow-ups

- **F1, the image test** (`plain_delete_and_redistribute_after_flip_copy`).
  - I1: the doc quotes S-STORE `:370`, `:371` and `:1111` verbatim and names both kills with the set each maps. I3: `root` is 3. I4: `s1_flip` answers 2. I5: `Removed`. I6: the pack events, `[]` and then `[PackReady { parent: 3, left: 1, right: 2, outcome: Redistributed { moved: 25 } }]`.
  - I2 is the precondition, in `free_after_flip_copies_the_page`'s form: each page is pinned, latched shared, found dirty in epoch 1, released, and then its cells are recorded. A page clean at the flip would reach image 1 through its durable slot, and a lost copy would show nowhere.
  - I7, the mapped set, and I8, the cells, are the kills. `s2_tree_pages` reads image 1 through `WbFile::peek`, verifies each page against its reference and walks the map pages; it never touches the pool. As I7 has already fixed the key set, I8's loop compares each of the three recorded pages.
  - G1 (`:601`) and G2 (`:199`) mark a page dirty in epoch 2 with no copy, so image 1 has no slot for it: `[1, 3]` and `[2, 3]`, measured.
  - **I8 is load-bearing, though no binding mutant reaches it.** Under three faults of the gate's own that change the page first and copy after (O1, O2, O3), I7 passes, because every page is mapped, and the test dies at I8: on page 1, on page 2 and on page 3.
  - **Where `L`'s copy is made.** `step` runs the caller's removal before `apply` (`src/btree/pack.rs`, "4. The caller's own removals", then "5. The step"). In a right-case pack the removal is `remove` on `L`, which calls `mutate` (`src/btree/delete.rs:278`): L's copy is made there, and `:597` finds the frame already at epoch `e`. In a left-case pack the removal runs on the affected leaf, the right child, and `:597` is the left neighbour's first mutation. Verdict A-4b's follow-up asks the test to kill "a redistribute's `R`, or likewise L or P". `R` and `P` are killed (G1, S2). `L` cannot be, by the two cases that follow-up itself specifies.
- **F2 (a), the fit test** (`row_i_pack_inner_unequal_separators`).
  - It is `row_i_pack_inner`'s form with `R`'s separators at the table's lengths: A is 300 then eleven of 16; B is 16, 300, then ten of 16. `R`'s cell `i` is `(leaf(105 + i), sep(106 + i))`, `sep_before`'s form at another length.
  - `own_inner_k` is the sentence at `docs/S-STORE.md:439`: for `k` children the sum is `used_l + 14 + len(sepP)` and `R`'s first `k − 1` separators at `14 + len` each, and the answer is the largest `k` within the budget. The code's loop (`src/btree/pack.rs:434–451`) has the same shape, as it must: both are the sentence.
  - S4 to S6: `L` is 3120, `P`'s separator 16 bytes, and `own_inner_k` answers 1 in A and 2 in B (3150 + 314 = 3464 and 3180 + 314 = 3494, both past 3444).
  - S7 is the kill. Under G4 the loop steps over the 300-byte separator in A (3150 + 9 × 30 = 3420, so `moved: 10`) and counts it one child early in B (`moved: 1`). Measured, on row A.
  - S8 to S11 are §6.5's cell lists: `L` gains `(l_right, sepP)` and `R[..want − 1]`, and its right child is `R[want − 1].child`; `R` keeps `R[want..]`; `R`'s k-th separator, 300 bytes, rose into `P`; `L` is at 3150 and 3180, within the budget. S12: every leaf's key reads, `check()`, `leak_check`.
  - **S8 is load-bearing beyond S7.** Under O4 the outcome is right and `L`'s right child is not.
- **F2 (b) and (c), the two boundary tests.**
  - The rule is §6.5 "Who calls pack" (`docs/S-STORE.md:450`): "when `used < U/4`, while it still holds the parent". The code: `due` reads `pack::used(&first.copy)? < pack::quarter(…)` (`src/btree/delete.rs:165`); `keeps_parent` reads `used − max_leaf_cost < quarter` (`src/btree/write.rs:371–378`, the comparison at `:375`). Both are a strict `<`.
  - Each test puts one row at the bound and one a byte under it, and reads the bound from the page's own bytes through `page`'s readers. `own_used` is `U` less `page::free_bytes` less `page::hole_bytes`, never `pack.rs`. D3 makes the removal on a copy with `page::leaf_find` and `page::leaf_remove`, as `removed_copy` does.
  - `delete_is_due_below_the_quarter_not_at_it`: `L` is 1113 and 1112 (D1); the copy with the removal made is 1013, exactly `U/4`, and 1012 (D3); the parent is kept in both rows. The kill is the hook's record (D6): `[(None, 1)]`, no pack, against the merge's `[(Some(PackReady { … Merged }), 1), (None, 1)]`.
  - `delete_keeps_the_parent_below_the_quarter_not_at_it`: `L` is 2026 and 2025 (E1), less `Q` 1013 and 1012 (E3). The kill is E5: `[(None, 0)]`, the parent released, against `[(None, 1)]`.
  - **Both directions of each bound are caught.** G6 (`<=`) and S3 (`used + 1 < U/4`) at D6, on rows 113 and 112. G7 (`<=`) and S4 (`used − Q + 1 < U/4`) at E5, on rows 26 and 25. A test that passed with either bound moved by a byte would pass one of these four. None does.
  - `Q` equals `U/4` at every page size (`max_leaf_cost` is `cell_budget`, `src/page.rs:367–398`), so the parent's rule reads `used < 2 · U/4`: the rows sit at 2026 and 2025 against 2026.
- **Docs and limits.** The seven doc comments quote S-STORE `:47`, `:370–371`, `:439`, `:450` and `:1111` and `Safe::Delete`'s doc verbatim, and each states its kills. The marker comment is the card's line.
- **Work 1.2, verdict A-4b's NIT-1.** The card's Old and New blocks show the line at 24 spaces. On the Base the text occurs 0 times at 24 and once at 20 (`:653`). The worker applied the New text at the file's 20. That is the faithful reading: the block's indentation is the card's slip, the edit is its text, and 24 columns would be a second change, off rustfmt's layout, which line 6 checks (Limit 5).

## 4. Mutation evidence (GATE-PROMPT step 4)

The method is in the `Mutants:` line. Twenty-two rows on twenty-two fresh extracts of the commit: the mutant rows and the probes from 06:11:33 to 06:16:12, CONTROL first, then three probe rows from 06:38 to 06:39; and the crate's whole suite under S1 and O5, from 06:17 to 06:38.

| Row | The edit | Caught at |
|---|---|---|
| CONTROL | none | the binary's 19 pass |
| G1-REDIST-R-NO-COPY (card 1) | `apply`: `R`'s `mutate_at` is `mark_dirty` | image test, I7 (`:1890`): left [1, 3] |
| G2-REMOVE-NO-COPY (card 2) | the no-pack removal marks the leaf dirty | image test, I7: left [2, 3] |
| G4-INNER-FIT-INDEX (card 3) | the fit reads `R`'s separator `k` | fit test, S7 (`:2007`): row A, `moved: 10` for 1 |
| G6-DUE-LE (card 4) | `due` at `used ≤ U/4` | due test, D6 (`:2167`): row 113 packs |
| G7-SAFE-LE (card 5) | `keeps_parent` at `used − Q ≤ U/4` | parent test, E5 (`:2263`): row 26 keeps, 1 for 0 |
| S2-REDIST-P-NO-COPY (suggested) | `apply`: `P`'s `mutate_at` is `mark_dirty` | image test, I7: left [1, 2] |
| S3-DUE-LT-ONE (suggested) | `due` at `used + 1 < U/4` | due test, D6 (`:2144`): row 112 does not pack |
| S4-SAFE-LT-ONE (suggested) | `keeps_parent` at `used − Q + 1 < U/4` | parent test, E5 (`:2261`): row 25 releases, 0 for 1 |
| S1-REDIST-L-NO-COPY (suggested) | `apply`: `L`'s `mutate_at` is `mark_dirty` | **UNCAUGHT**: the named test, the binary and the crate's suite (530 passed) |
| O1-REMOVE-COPY-AFTER-CHANGE | `remove`: `leaf_remove` before `mutate` | image test, I8 (`:1896`): (20, 20), page 1 |
| O2-REDIST-R-COPY-AFTER-CHANGE | `R` is rebuilt before its `mutate_at` | image test, I8: (10, 30), page 2 |
| O3-REDIST-P-COPY-AFTER-CHANGE | `P`'s separator is replaced before its `mutate_at` | image test, I8: (10, 30), page 3 |
| O4-RISER-OFF-BY-ONE | the riser is `R`'s cell `k` | fit test, S8 (`:2012`); two older tests also |
| O5-FIT-GE | the inner fit stops at `acc ≥ budget` | **UNCAUGHT**: the fit test, the binary and the crate's suite (530 passed) |
| O6, O7, O8 (probes) | `<` for `<=` at `:335` and `:419`; `>=` for `>` at `:357` | **UNCAUGHT** by the binary, 19 passed under each; the crate not run |
| X3, X4 (probes) | the left case, appended to the extract | passes on the correct build; under S1, its I7: left [2, 3] |
| X1, X2 (probes, a first attempt) | the same, with a wrong separator | fails on the correct build at its own `is_removed`: the probe's slip, nothing rests on it |

- **Each test judges what it is named for.** Under G1, G2, G4, G6, G7, S2, S3, S4, O2 and O3 only the named test fails in the binary: 18 passed, 1 failed.
- **S1, where the card's prediction does not hold.** The card's "Gate's own, suggested" says REDIST-L-NO-COPY fails the image test at case (10, 30) with `[2, 3]`. It does not, for the reason §3 gives. The probe of the left case (X3, X4) is the committed test's own loop over a root with `L` of 30 cells and `R` of 10: the delete of `R`'s first key gives `PackReady { parent: 3, left: 1, right: 2, outcome: Redistributed { moved: 4 } }`. On the correct build image 1 maps `[1, 2, 3]` with the recorded cells. Under S1 it maps `[2, 3]`.
- **O5 to O8, probes of the gate's own and not the card's.** O5 differs from the code only where an inner fit's sum is exactly 3444, and no fixture reaches it: the crate's 530 tests pass under it. The three other comparisons against the budget in `make` are in the same case by `btree_delete` (O6, O7, O8: 19 passed each); the crate was not run under those three.
- **The first attempt of the left-case probe** (X1, X2) gave its root the separator `[0x03]`, which is above `R`'s keys, so the delete answered `Absent` on the correct build. Its output is kept apart, and nothing in this verdict rests on it. X3 and X4 are the corrected run. X1's second probe, which is independent of that fixture, is NIT-2's measurement.
- **No mutant was applied in a git worktree.** Each lived in its own extract under `~/.cache/nv3-target/gate-A-4b-F1-mut/`. The worker's worktree is clean at `e70057bb`, and its `delete.rs`, `pack.rs` and `write.rs` are the commit's blobs.

## 5. Findings

No DEFECT.

- **GAP-1, a redistribute's `L` after a flip (the data-loss line; follow-up A-4b-F1-F1).** `apply` mutates `L` through `mutate_at` at `src/btree/pack.rs:597`, as it must (§5.6: "`write_guard(frame)` is the only way to mutate a page"). The committed image test cannot see that call skipped, because in its right case the removal has already made `L`'s copy. In the left case the left neighbour's epoch-1 content is lost under the mutant, and no test reads an image there. The code is right; the pin is missing.
- **GAP-2, the pack budget's own edge (follow-up A-4b-F1-F2).** §6.5 puts a merge at `used(L) + used(R) ≤ F_PACK·U` and a redistribute's prefix at `used(L) ≤ F_PACK·U`. Four comparisons in `make` carry that bound (`src/btree/pack.rs:335`, `:357`, `:419`, `:447`). Measured: O5 survives the crate's suite, and O6 to O8 survive `btree_delete`, so no test that ran under them depends on a sum of exactly 3444 at 4096 bytes. The delete fixtures use cells of 100 bytes and the inner ones 30, and 3444 is divisible by neither; the new rows' sums are 3150, 3180, 3464 and 3494. The code is right; the pins are missing. This is outside the card's tables, whose F2 (a) is the fit's index, so it is no defect of the card or of the work. Verdict A-4b reads "Every other condition, range bound and step order in `make` … is pinned by a caught row": these four bounds are not.
- **NIT-1 (the card).** Work 1.2's Old and New blocks show 24 spaces where the Base's line has 20. The worker read it right (§3).
- **NIT-2 (hardening a later card that edits this file may take; measured on the correct build).** I8 compares cells, a projection of the page. In both cases each of image 1's three pages equals its pre-flip frame in bytes 4 to 4095 and differs only in bytes 0 to 3, the first four of the 44-byte header. A comparison of those 4092 bytes would pin the copy's slot array and holes as well as its cells. The card's table chose cells, so the diff is the table.
- **NIT-3 (diagnostics).** I2's `assert!(g.is_dirty() && g.content_epoch() == 1, …)` prints no values when it fails. It is the neighbour's form (`free_after_flip_copies_the_page`, Base `:954`), and the card's row writes the expectation as the pair `(true, 1)`.

## 6. The worker's RESULT, checked

- Lines 1 to 8 pass, as the runner's log says. The gate's own runs reproduce lines 2, 3, 5, 6, 7 and 8, and the fresh gate's test step runs the crate whole.
- The five mutants each fail the test named for them, with the messages the worker read from the code (I7, I7, S7, D6) and, for G7, from the binary line 4 left (E5). All five are observed here, at those steps and with those values.
- The worker's judgment calls hold. NIT-1 at 20 spaces (§3). rustfmt's three re-layouts of the gate's text leave its statements as they were. The inner test's per-leaf message ends "after the pack", which keeps line 7's count at 1; the card fixes no message for it. No expected value of a table was changed: the tail-112 row's "L before" is the table's 1112.
- The RESULT's anomalies are the orchestrator's, and nothing here touches them. The `packed-refs.lock` message came from the runner's read-only common directory after the commit was written; the commit's parent is the Base and its tree is clean. Line 1 took 17 m 28 s under load. `a4bf1-mut/` (587 MB) is under the card's target.

## 7. Carried to later cards (not follow-ups of this verdict)

- **A-4b-F3** (QUEUE row: the left case's second pin, G8) builds a delete in a rightmost leaf that packs with its left neighbour on `WbFile`: the shape A-4b-F1-F1 needs. Its author may take the image check there, or leave it to A-4b-F1-F1.
- **The GC sweep**, when its card comes, will want the same pins after a flip: unless it removes cells before `apply`, `:597`, `:601` and `:605` are each a page's first mutation there. G1 and S2 pin `R` and `P`; A-4b-F1-F1 pins `L`.
- As the card's Notes say: A-4b-B edits `src/btree/delete.rs`, and rows 2 and 4's old texts must still occur once; verdict A-4b's NIT-2, the `damaged(…)` the `Safe::Delete` arm lacks, is for the next card that edits `src/btree/write.rs`.

## Follow-ups

- **A-4b-F1-F1** (tests-only: `crates/nucleus-store/tests/btree_delete.rs`; Gate: P, tier S by OWNER DECISION 2026-12-01 item (1); the data-loss line). *A redistribute's `L` as a first mutation after a flip: the delete's left case.*
  - **The gap.** Mutant REDIST-L-NO-COPY (`src/btree/pack.rs:597`, `mutate_at(op, events, e, sides.l)?;` becomes `held_mut(op, sides.l)?.mark_dirty(e)?;`) survives `btree_delete` and the crate's suite, 530 tests. In a delete's right case the removal has already mutated `L`; in the left case `:597` is the left neighbour's first mutation in the new epoch, and under the mutant image 1 loses that page.
  - **Work.** A fifth case in `plain_delete_and_redistribute_after_flip_copy`, on `wb_store()`: a root (3) over `L = side_leaf(0x01, 30, 100)` and `R = side_leaf(0x02, 10, 100)`, separator `[0x02]`. Record every page's cells while each is dirty in epoch 1, as the test does; `s1_flip` answers 2; `delete(side_key(0x02, 0))`, `R`'s first key, answers `Removed` with `[PackReady { parent: 3, left: 1, right: 2, outcome: Redistributed { moved: 4 } }]` (`R`'s copy is 900, under 1013; 3000 + 900 is past 3444; 3000 + 4 × 100 = 3400 is within it, and 3500 is not). Then `s1_checkpoint` and `s2_tree_pages`: image 1 maps `[1, 2, 3]`, each page with its recorded cells; `leak_check_wb` holds.
  - **Done when.** REDIST-L-NO-COPY fails the test at its I7: left `[2, 3]`, right `[1, 2, 3]`; the correct build passes. The gate measured both: its probe, `gate_left_case_redistribute_after_flip_copy`, is `PROBES` in `~/.cache/nv3-review/gate-A-4b-F1/tools/mutants.py`, and its runs are X3 and X4 under `~/.cache/nv3-review/gate-A-4b-F1/mut/`.
  - **Suggested rows.** In the same case, REDIST-R-NO-COPY and REDIST-P-NO-COPY, and the three copy-after-change forms of §4 at `:597` and `:605`.
  - **Counts.** `btree_delete` holds 20 tests, or the one test holds five cases; the card's lines 2, 3 and 7 change with that choice.
- **A-4b-F1-F2** (tests-only: `crates/nucleus-store/tests/btree_delete.rs`; Gate: P, tier S by OWNER DECISION 2026-12-01 item (1)). *The pack budget's own edge: a sum of exactly `F_PACK·U`.*
  - **The gap.** §6.5: a merge when `used(L) + used(R) ≤ F_PACK·U`, and a redistribute's "longest prefix that keeps `used(L) ≤ F_PACK·U`". Four comparisons in `make` carry the bound: the leaf merge (`src/btree/pack.rs:335`, `both <= fit`), the leaf fit (`:357`, where `with > fit` breaks), the inner merge (`:419`, `all_three <= fit`) and the inner fit (`:447`, where `acc > fit` breaks). No fixture's sum is exactly 3444 at 4096 bytes, so each reads the same under its mutant. Measured in this verdict's §4: O5-FIT-GE at `:447` survives the crate's suite, and O6 to O8 at the other three survive `btree_delete`.
  - **Work.** In `row_i_pack_inner_unequal_separators`'s form, one row whose inner fit lands on the budget: `L` at 3120, `P`'s separator 16 bytes (3150), `R`'s first separator 280 bytes (3150 + 14 + 280 = 3444), the rest short. `own_inner_k` answers 2, since the sentence's "longest prefix" takes a child that lands on `F_PACK·U`, so the outcome is `Redistributed { moved: 2 }` and `L` is at 3444 after; under `>=` it would answer 1. For the other three comparisons, a row each on a pair whose sum is exactly 3444, which `cell_of_cost` can build (for example 24 cells of 100 bytes and one of 44, beside 10 of 100): merged under the two merge tests, and the first cell taken under the leaf fit.
  - **Done when.** Each of the four mutants (`<` for `<=` at `:335` and `:419`, `>=` for `>` at `:357` and `:447`) fails the row named for it, the budget read in the test as `page::usable(4096) * 85 / 100` and never from `pack.rs`; the correct build passes.

Evidence, `~/.cache/nv3-review/gate-A-4b-F1/`:

- `gate.stdout` and `gate.stderr`, the fresh gate's output, with `03-gate-summary.txt`;
- `01-diff.patch` and `02-structure.txt`, the diff and its structural checks; `03-card-quote.txt` against `03-gate_extra-2-43.txt`, the card's quote of the A-4b gate's probe;
- `04-mut-run.out`, `05-mut-compiled.txt` and `06-mut-panics.txt`, the mutant run, and `mut/`, each row's diff, build log, run logs and summary; `08-after.out`, Acceptance lines 2, 3 and 6 and the crate's suite (rc 0, 530 passed) under S1 and O5, with `mut/<ROW>/crate.log`;
- `acc/`, Acceptance lines 2, 3 and 5 to 8 as run;
- `tools/`, the gate's scripts.
