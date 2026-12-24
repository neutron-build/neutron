Card: A-4b-C-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude Code session 3809e0fd-56b7-4f67-915c-7f2540818ab7 (claude-opus-5-6), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the P gate of A-4b-C and A-4b-C-B; it wrote neither card nor any commit under review
Date: 2026-12-23
Gate-exit: GATE EXIT=0
Commit: e815ebf3073cf729f51b45c37d5652eb21ba9cd5
Mutants: the card's 6, each caught by split_at_every_level_after_flip_copies_every_page and at the place its table names: LEAF-SPLIT-NO-COPY (image 1 lacks page 1), LEAF-SPLIT-COPY-AFTER (page 1's bytes), INNER-SPLIT-NO-COPY (lacks 13), INNER-SPLIT-COPY-AFTER (13's bytes), ROOT-SPLIT-NO-COPY (lacks 36), ROOT-SPLIT-COPY-AFTER (36's bytes) | the gate's own in write.rs, 13: 8 caught, 5 UNCAUGHT (FIT-CA-PRUNE, SPLIT-LEAF-CA-PRUNE, SPLIT-LEAF-MARKS-NC, SPLIT-LEAFROOT-NC, SPLIT-LEAFROOT-CA: A-4b-C-B-F1)
Followups: A-4b-C-B-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `e815ebf3073cf729f51b45c37d5652eb21ba9cd5`. The new test pins the copies at `src/btree/write.rs:772`, `:861` and `:950` in both forms, and its values follow from S-STORE. No DEFECT. One follow-up of the data-loss class: the page-local prune's order and a leaf root's split.

## 1. Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, through a shallow `--no-local` clone; scaffold id `f2426f789a65b7798a7f60ec70bdea971237111d`, no `EXTRACT FAILED`. Run in the `prio` slot under `systemd-run --user --scope --quiet -p CPUWeight=10000`, started before the review, `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4b-C-B`.
- `fresh-gate: commit e815ebf3073cf729f51b45c37d5652eb21ba9cd5`; `fresh-gate: base f2426f789a65b7798a7f60ec70bdea971237111d`; `fresh-gate: checks passed (5216 files hashed in 3.42 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 115 `test result:` lines: 1394 passed, 0 failed, 1 ignored.
- Stderr is one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`; script exit 0.

## 2. Scope

- One file, `tests/write_guard_tree.rs`, +117/-10. Rebuilt from the base, the card's 7 Old/New pairs and its block give the file byte for byte. The removed lines are doc text and imports. `split_after_flip_copies_every_mutated_page` gains one assertion and loses none. `#[test]` count: 3 to 4.

## 3. Values, recomputed from S-STORE (`recompute.py`)

- `U` = 4052. Leaf 1: 12 × 322 = 3864 fits and 13 × 322 = 4186 does not, so it splits (§6.4). The separator is the shared 300 bytes and one more, a cell of 315; page 13 holds 11 × 344 = 3784, and 3784 + 315 = 4099 does not fit, so it splits. The root would hold 12 × 344 = 4128, so it splits too.
- §6.3's root split makes two pages, the leaf's and page 13's splits one each: 36 + 4 = 40 pages, height 4. §13 puts exactly the 36 pages of epoch 1 in image 1.
- The bytes are compared past the 4-byte `crc` (§3.1). The header's `epoch` is inside the comparison and is 1 on both sides.

## 4. Mutants

- Method: one tree under `~/.cache/nv3-target/gate-A-4b-C-mut`, tip 4a8ee45c with e815ebf3's `write_guard_tree.rs`, so both cards' tests are present. Before each row every file is compared with the commits' bytes and rewritten where it differs; each edit's old text is count-asserted to occur once. This replaces "one fresh extract per mutant". The controls pass.
- My no-copy rows keep the mark and the `FirstMutation` event, so a kill is the lost copy's and not a missing event's.
- Tree rows ran `btree_space`, `btree_delete` (less its `row_i_pack_inner*` and `row_i_pack_leaf*` tests), `write_guard_tree` and `btree_split`; the first 23 also `btree_prune` and `btree_model`.
- The surviving tree rows were then put into one build, each in its no-copy form, and the 19 test binaries that name the tree ran whole: 154 passed, 0 failed (`mut/comb.out`).
- The three sites of the audit, both forms: all six caught, by the new test alone, each naming its page. My own no-copy forms of the three agree.
- Caught too: an insert that fits, no copy and copy after; an ancestor that absorbs, both forms.
- **UNCAUGHT, five** (A-4b-C-B-F1). A probe of the gate's own, never committed (`probe.rs`: three trees, one insert each after a flip, image 1 compared), passes on the correct build and fails under each of the five. So each is a real loss of image content and not an equivalent edit:

| Mutant | The edit | The probe |
|---|---|---|
| FIT-CA-PRUNE | `fit`: the copy after the prune's removals | image 1's leaf has other bytes |
| SPLIT-LEAF-CA-PRUNE | `split` at `:772`: the same | the same |
| SPLIT-LEAF-MARKS-NC | `split`: no copy where the prune marked an entry | image 1 lacks the leaf |
| SPLIT-LEAFROOT-NC | `split`: no copy where the leaf is the root | image 1 lacks the root |
| SPLIT-LEAFROOT-CA | the root's copy after its rewrite | image 1's root has other bytes |

## 5. Findings

- DEFECT: none. The five are outside the card's claim; its note "a leaf root's split shares the `mutate` at `:772`" is true of today's code, and the follow-up pins it against a later split of that call.
- NIT: the new test's doc says the leaf's separator "is as long" as the 330-byte ones; it is 301 bytes. The fixture holds either way.
- Not run: the card's Acceptance lines as such (the gate covers the crate's tests, lint and format; sections 2 and 4 cover the rest).

## Follow-ups

**A-4b-C-B-F1** (DATA-LOSS CLASS, tests only). No test has a page-local prune after a flip, nor a leaf root that splits after one. If the copy at `write.rs:677` or `:772` moved below the loop that applies the prune's marks, or were skipped for a leaf root, image `k` would lose entries or the whole page, and every test binary that reaches the tree passes (19 binaries, 154 tests). The code is right today. Wanted: three image tests in `tests/write_guard_tree.rs`, as in the gate's `~/.cache/nv3-review/gate-A-4b-C/probe.rs`: a leaf root of 40 cells of 100 bytes that splits; the same with an older version and `w` = 10, where the prune makes the insert fit; and a leaf under a root whose insert both prunes and splits.
