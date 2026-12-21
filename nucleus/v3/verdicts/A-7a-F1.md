Card: A-7a-F1
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: S (OWNER DECISION 2026-12-01 item (1): tests only, no src/ file in Touch)
Gate-model: zai-coding-plan/glm-5.4
Gate-session: T3 Code review sub-agent (GLM 5.4, zai-coding-plan/glm-5.4) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the gate of card A-7a-F1; it wrote neither the card nor any commit of the branch, and is not the orchestrator
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: 0b97616aab59770362855a653641e7e488b48274
Mutants: each row on its own fresh `git archive 0b97616a nucleus/v3 nucleus/v2 | tar -x -m` extract, six files hashed against the commit's blobs, exact count-asserted edits (each diff kept), nucleus-store's lib and both test binaries compiled in every row and none taken fresh, one row at a time with CARGO_BUILD_JOBS=4 in the gate's own target, the four new tests of `ck_reserve` by name and `write_guard_tree` whole, libtest's whole output kept | CONTROL -> the five pass (ck_reserve 4 passed, write_guard_tree 3 passed) | COPY-AFTER-ENTRY -> eviction_copies_the_mapleaf_before_the_entry_changes, at A8 (`tests/ck_reserve.rs:1593`): "image 1's page 1 is its epoch-1 content, not the epoch-2 marker the eviction wrote: the entry set copied MapLeaf 0 after it changed the entry (COPY-AFTER-ENTRY)", left Some(193), right Some(17) | WG-FIRST-PAGE-ONLY -> split_after_flip_copies_every_mutated_page, at B6 (`tests/write_guard_tree.rs:385`): "image 1 has 5 pages where its twin, which made no insert after the flip, has 6: a page an operation mutated after its first lost its epoch-1 copy (WG-FIRST-PAGE-ONLY)", left 5, right 6 | W4-ERROR-IGNORED -> wg_freed_page_answers_invalid, at C5 (`tests/ck_reserve.rs:1641`): "write_guard answered Ok(()), not Invalid for a freed page: W4's error must reach the caller (W4-ERROR-IGNORED)" | INSTALL-ERROR-IGNORED -> wg_second_copy_refusal_answers_internal, at E8 (`:1742`): "write_guard answered Ok(()), not Internal for install's refusal: the error must reach the caller (INSTALL-ERROR-IGNORED)" | DECISION-ERROR-IGNORED -> wg_epoch_above_e_answers_internal, at F4 (`:1818`): "write_guard answered Ok(()), not Internal for a content epoch above e: the refusal must reach the caller (DECISION-ERROR-IGNORED, CE-ABOVE-NOT-REFUSED)" | CE-ABOVE-NOT-REFUSED -> wg_epoch_above_e_answers_internal, at F4 (`:1818`), the same message | card's suggested NO-COPY-BYTES -> eviction_copies_the_mapleaf_before_the_entry_changes at A8, left None, right Some(17); split_after_flip_copies_every_mutated_page in `tree_image`'s T7 ("the insert of ek(221, 5) after the flip answered Err(Internal("an epoch copy's header does not decode, which the engine made (S-STORE §9.2): corrupt page: page kind 0 is not 3-9")), not New") | card's COPY-SKIPPED -> eviction_copies_the_mapleaf_before_the_entry_changes at A5 (`.expect`: "MapLeaf 0's epoch copy, which the eviction's entry set made"); split_after_flip_copies_every_mutated_page at B5 ("the twin's image 1 holds exactly one Inner page", left 0, right 1) | gate's own G1 W4-FREED-ANSWERS-INTERNAL (the freed refusal with its text, as `Internal`) -> wg_freed_page_answers_invalid at C5 | G2 W4-FREED-ERROR-NOT-MARKED (the error returned, the mark dropped) -> wg_freed_page_answers_invalid at C6 ("the mark was made while the page's latch is held", left None, right Some(InternalError)) | G3 CE-ABOVE-ANSWERS-INVALID -> wg_epoch_above_e_answers_internal at F4 | G4 CE-ABOVE-WRONG-TEXT ("exceeds" for "is above") -> wg_epoch_above_e_answers_internal at F4 | G5 INSTALL-REFUSAL-ANSWERS-INVALID -> wg_second_copy_refusal_answers_internal at E8 | G6 WG-LAST-PAGE-ONLY (the inverse of the card's row 2) -> split_after_flip_copies_every_mutated_page at B6, left 1, right 6 | G7 COPY-TAIL-BYTE-WRONG (the copy's last byte flipped after the copy) -> eviction_copies_the_mapleaf_before_the_entry_changes at A8 (S2's read refuses the image: Corrupt("byte 4095 after the map refs is not zero")); split_after_flip_copies_every_mutated_page at B2 (T9's `s2_tree_pages` refuses with the same text) | no UNCAUGHT row
Followups: none

## Verdict in brief

**MERGE** on `0b97616aab59770362855a653641e7e488b48274`. Gate-tier S by the owner's decision of 2026-12-01 item (1): a tests-only card, no file under `src/` in its Touch list. GATE-PROMPT steps 1 to 7 at tier R depth, the card's risk tier. The card read is `cards/A-7a-F1.local.md` at sha256 `bab0933bab4b60b7e8100b011a4c7ae253f8544e9d4724a2497f293d6c1ec4fc`, with its rulings OP-1 to OP-6 and its fix to line 4.

- **The diff is Work 1 and Work 2 and nothing else.** Two files, +477/−5, one commit. The five removed lines are the card's five Old blocks. With those five doc edits applied, the Base's two files are a byte-for-byte prefix of the tip's, so every existing test, helper and other doc line is unchanged: `ck_reserve` goes from 5 to 9 tests, `write_guard_tree` from 2 to 3, plus one helper (`tree_image`) and one section comment. Nothing under `src/`, no manifest.
- **Each new test asserts its table, and no assertion is weaker than it.** Every row of Work 1.3 to 1.6 and of Work 2.5 is in the diff with the table's expected value, and the six messages are the card's text at runtime (rustfmt's `\` continuations aside). A8 reads image 1's page 1 through the file (`Some(&0x11)`), B7 the whole tree image against the twin's. C5, E8 and F4 match the error's variant and text first (C5 its SQLSTATE too), then the mark under the latch, the page and the reserve as they were, and `Stopped` at the next acquisition.
- **Every mutant is caught, at the step the card names**: the six rows of its table, its two suggested rows, and seven of the gate's own (§4). The control passes.
- **No DEFECT.** Three NITs, none a follow-up card.

## 1. Gate run (GATE-PROMPT step 1)

- The scaffold's `fresh-gate.sh` and `git-env.sh` came out through the shallow `--no-local` clone with hooks off. The printed scaffold id was `0ad2a5d5b093ccf0bb9dcd92a5fde69b4d32d6fc`, the Base itself. No `EXTRACT FAILED`.
- The run started as soon as the inputs were read and before the diff was reviewed, under `systemd-run --user --scope --quiet -p CPUWeight=10000`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-7a-F1` and `CARGO_BUILD_JOBS=4`, with no other cargo job beside it, from `~/Workspace/neutron-v3`, on the full id. It ran from 18:37:15 to 18:55:25.
- `fresh-gate:` lines:
  - `fresh-gate: commit 0b97616aab59770362855a653641e7e488b48274`
  - `fresh-gate: base 0ad2a5d5b093ccf0bb9dcd92a5fde69b4d32d6fc`
  - `fresh-gate: checks passed (5194 files hashed in 1.54 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
- Steps: test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`.
- The test step ran nucleus-store whole. The workspace's 113 `test result:` lines: 1320 passed, 0 failed, 1 ignored, no line that is not `ok`. The log runs with `-q` and names no binary. `ck_reserve` is the 9-test block, 9 passed in 78.19 s, under libtest's note that `t_epoch_reserve_two_exhausters` ran over 60 seconds. `write_guard_tree` is named by the control row and by Acceptance line 2 below: 3 passed.
- Literal last line: `GATE EXIT=0`. Script exit 0. Stderr is empty, 0 bytes. No known load row and no flake.
- The worker's worktree was at the expected tip and clean, and nothing was built or edited in it. The scaffold extract was removed afterwards.

## 2. Scope and Acceptance

- `git diff nucleus/v3-scaffold...HEAD --stat`: `tests/ck_reserve.rs` (+331/−1) and `tests/write_guard_tree.rs` (+146/−4). Both are in the Touch list, and nothing protected is touched.
- **Acceptance lines 2, 3 and 5 to 8, verbatim, each as `/bin/sh -c` runs it** from the root of a fresh `--no-local` clone of the card branch, with a local ref `nucleus/v3-scaffold` at `0ad2a5d5`: each rc 0.
  - Line 2: `test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s`.
  - Line 3: `test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 5 filtered out; finished in 0.02s`.
  - Line 5: `ok: nothing under src/ changed; timing words in the added lines: none`.
  - Line 6: `ok: lint and format`.
  - Line 7: `ok: five top-level tests by name and one helper; the binaries hold 9 and 3 tests; no gate probe is left; the doc edits of Work 1.1 and 2.2 are in`.
  - Line 8: `scope: ok`.
- Line 1 is the fresh gate's (§1), and line 9 is the fresh gate. Line 4 is the worker's evidence. The gate's own mutant run (§4) applies the same six edits by its own script and does not use the card's.
- No Acceptance line is weak under the interim rule: lines 2 and 3 take cargo's stdout and check an exact passed count, and line 4's script judges libtest's summary by exact counts and the failing test's name.
- Independently of the lines, the 477 added lines hold no timing or environment word, no `unsafe`, `allow` or TODO, and no thread and no hook. `tree_image` has no `unwrap`, `expect` or `panic!`. Each of the 40 `unwrap()`s is inside a `#[test]` fn, and each new test is a top-level `#[test]` on `StdPrimitives`.

## 3. Correctness: the tests against the card and the follow-ups

- **F1 (a), the map site** (`eviction_copies_the_mapleaf_before_the_entry_changes`). Page 1 is first touched in epoch 2 under a MapLeaf at content epoch 1 that the map phase has not taken, with no MapLeaf pre-touched (no `s3_touch_leaves`). It is evicted through `evict_frame`, whose E5 reaches `set_entry_locked` (`src/buf/evict.rs:390`). A5 and A6 pin that the entry set's copy of MapLeaf 0 exists at content epoch 1. **A8 is the kill**: S2's image reads page 1 at `0x11`. A9 compares the whole image with the oracle, and A10 the pool's `0xC1`.
- **F1 (b), the tree site** (`split_after_flip_copies_every_mutated_page`). T5 pins every page dirty at content epoch 1 before the flip. B5 pins that the twin's image holds one Inner page at its root, so the tree has an inner root. B4 pins that the inserts split leaves: 6 pages at the flip and 11 at the end, measured. **B6 and B7 are the kills**: image 1 has the twin's pages and their cells. `split` mutates the leaf (`src/btree/write.rs:657`) and then its ancestor (`:708` or `:746`; a root split at `:835`), as the test's doc says.
- **F2, the three error answers.** Each test judges in the order the card's "For the gate" sets.
  - The answer comes first. C5: `Invalid` with its text and SQLSTATE `InternalError`. E8: `Internal` containing "an install of a second epoch copy of Lpid(2)". F4: `Internal` with the message exactly.
  - Then the mark, while the page's latch is still held.
  - Then the page and the reserve as they were.
  - Then `Stopped(InternalError)` at the next pin.
  - The answers are matched with `matches!` and never `assert_eq!`, since `StoreError` has no `PartialEq`.
- **The reachability judgments (the Goal; OP-1 to OP-3), read on the code: all three hold. None looks wrong.**
  - OP-2. `ImageList::open_for` opens a list that is open with no record (`src/buf/imagelist.rs:596–600`), and `flip_refuses_open_list` still asserts 2 then 3 with `image == Some(2)` (`tests/ck_unit.rs:465–469`). A draw's install lists no record (`src/buf/reserve.rs:744–777`). E4, E5 and E6 assert each precondition, so a Base that refuses the second flip fails at E5 with its own value.
  - OP-3. `mark_freed` leaves the frame clean and freed in the table (`src/buf/pool.rs:2639–2640`). The pin of a resident frame reads no reference (`:1693–1711`), and `freed_frame_not_written` finds the frame there after `s3_free` (`tests/wb_unit.rs:3048–3068`).
  - OP-1. `Pool::write_guard` takes `e` from its caller (`:2931`), so the stale `e` reaches the `ce > e` refusal (`:2850–2854`) with no seam. One precision, which the card's Goal and the test's doc both make: no store caller passes a stale `e` on the Base. `btree::mutate` and `set_entry_locked` each pass the epoch of a gate hold they hold, and a flip needs the exclusive gate. For store paths the refusal therefore stays what it is for, engine damage, and the test pins the pub function's contract, as the orchestrator's ruling keeps it.
- No hook, report, pool method or fixture is added. The twin gets no insert after its flip. No assertion is weakened, reordered or removed.

## 4. Mutation evidence (GATE-PROMPT step 4)

The method is in the `Mutants:` line. Sixteen rows on sixteen fresh extracts of the commit, from 19:00:09 to 19:01:11.

| Row | The edit | Caught at (libtest's message in the `Mutants:` line) |
|---|---|---|
| CONTROL | none | the five pass |
| COPY-AFTER-ENTRY | `set_entry_locked` calls `write_guard` after `set_map_ref` | `eviction_…` A8: left Some(193), right Some(17) |
| WG-FIRST-PAGE-ONLY | `mutate` marks an operation's later pages without `write_guard` | `split_after_flip_…` B6: left 5, right 6 |
| W4-ERROR-IGNORED | W4's error dropped | `wg_freed_page_…` C5: answered `Ok(())` |
| INSTALL-ERROR-IGNORED | W3's install error dropped | `wg_second_copy_…` E8: answered `Ok(())` |
| DECISION-ERROR-IGNORED | W2's error read as `false` | `wg_epoch_above_e_…` F4: answered `Ok(())` |
| CE-ABOVE-NOT-REFUSED | the `ce > e` refusal removed | `wg_epoch_above_e_…` F4: answered `Ok(())` |
| NO-COPY-BYTES (the card's suggestion) | the bytes never copied into the frame | `eviction_…` A8: left None, right Some(17); `split_after_flip_…` in T7: an insert answered `Internal` (a zero copy's header does not decode) |
| COPY-SKIPPED (the card's suggestion) | W3 removed | `eviction_…` A5: no copy to find; `split_after_flip_…` B5: left 0, right 1 |
| G1 W4-FREED-ANSWERS-INTERNAL | the freed refusal with its text, as `Internal` | `wg_freed_page_…` C5 |
| G2 W4-FREED-ERROR-NOT-MARKED | the freed error returned, the mark dropped | `wg_freed_page_…` C6: left None, right Some(InternalError) |
| G3 CE-ABOVE-ANSWERS-INVALID | the `ce > e` refusal with its text, as `Invalid` | `wg_epoch_above_e_…` F4 |
| G4 CE-ABOVE-WRONG-TEXT | "exceeds" for "is above" | `wg_epoch_above_e_…` F4 |
| G5 INSTALL-REFUSAL-ANSWERS-INVALID | the install refusal with its text, as `Invalid` | `wg_second_copy_…` E8 |
| G6 WG-LAST-PAGE-ONLY | `mutate` copies only an operation's later pages | `split_after_flip_…` B6: left 1, right 6 |
| G7 COPY-TAIL-BYTE-WRONG | the copy's last byte flipped after the copy | `eviction_…` A8: S2's read refuses the image; `split_after_flip_…` B2: T9's read refuses it |

- **The card's suggested NO-COPY-BYTES row says both copy-content tests fail "at A8 and at B7".** At the tree site the test fails before B7: the store itself refuses the insert whose copy's header does not decode (T7). That is a kill all the same.
- **Each test judges what it is named for.** Under a mutant of one site the other site's test passes: COPY-AFTER-ENTRY leaves `write_guard_tree` at 3 passed, and WG-FIRST-PAGE-ONLY leaves `ck_reserve` at 4 passed. Under each of the four error mutants (rows W4-ERROR-IGNORED to CE-ABOVE-NOT-REFUSED) only the named error test fails, and the other three pass.
- **A weak test would miss the gate's own rows.** One that judged an error by its mark or its SQLSTATE class alone would pass G1, G3, G4 and G5, since XX000 is XX000 in each of them. One that judged by the answer alone would pass G2, where the store is left unmarked. One that judged a copy by its presence alone would pass G7 at the map site, where A5 and A6 hold and only the image read refuses.
- **G7, where the copy's last byte is read.** In a leaf it is the first cell's last byte: under G7 `insert_after_flip_copies_the_leaf` reads `[0, 254]` for `[0, 1]`. In a map page S2's own check refuses it.
- **Under COPY-SKIPPED the twin's image is broken too** (B5: no Inner page). That is the evidence for NIT-2.
- **A failed first attempt of the gate's own runner.** It found no test executable, so it ran no test. Its output is kept apart in `mut/run1-tooling-failure/`, and nothing in this verdict rests on it. This table is the corrected run, and its build logs show nucleus-store compiled in every row.

## 5. Findings

No DEFECT.

- **NIT-1 (the worker's own note).** `tree_image`'s doc says "…where `insert_after_flip` is set, 300 entries … follow, each `Inserted::New`, and the tree is checked". That places T8's `tree.check()` in the `insert_after_flip` branch, and T8 checks in both.
- **NIT-2 (a sentence of the test's doc, taken from the card's "For the gate").** The sentence is "an oracle, not a second run of the code under test, since no mutation after the flip means no copy step runs there".
  - It is true for tree pages. The twin makes no tree mutation after its flip, so `btree::mutate`'s copy step never runs there, and that is what makes the twin the tree site's oracle.
  - It is not true of the map site. The checkpoint's own adoption (D1, `src/buf/step2.rs:532`) calls `set_entry_locked`, whose `write_guard` copies the twin's MapLeafs. Under COPY-SKIPPED the twin's image has no Inner page.
  - The sentence could read "no tree mutation after the flip, so `btree::mutate`'s copy step never runs there". No judgment of the test depends on it, since the map site is A8's.
- **NIT-3 (hardening a later card that edits this file may take; measured on the correct build).**
  - (a) B3 to B5 do not assert that the twin's image holds every page the tree had at the flip. `want.len()` and `want_at_flip` are both 6, so `assert_eq!(want.len(), want_at_flip)` would be free. It would close, for the twin itself, the "image that never held the page" case that the card's "For the gate" names.
  - (b) B7 compares `cells_in` of each page, which is a projection. The follow-up's sentence, "Image `e − 1` through `s2_tree_pages` equals the image of a twin store", could be read byte for byte. On the correct build all 6 common pages are byte-equal, so B7 could compare the bytes `s2_tree_pages` answers.
  - The card's table chose cells and the diff is the table, so neither is a defect here.

## 6. The worker's RESULT, checked

- Lines 1 to 8 pass, as the runner's log says. Line 4's summary lines are reproduced by the gate's own run: each mutant `FAILED. 0 passed; 1 failed`, the named test.
- The worker reported that line 4's script shows the failing step for one row only, F4. It is observed here for all six: A8, B6, C5, E8, F4 and F4, each with the card's message.
- The commit is attempt 1's, and attempt 2 made no edit, as the RESULT says. The tree is clean at `0b97616a`.
- The RESULT's formatting note holds: the runtime text of the six messages equals the card's.
- The RESULT's anomaly stands, and it is the orchestrator's to clear with the card's target. `~/.cache/nv3-target/A-7a-F1/a7af1-mut/` is 1.3 GB and still holds attempt 1's `fixed/` copy. Nothing was removed here.

## 7. Carried to later cards (not follow-ups of this verdict)

- OP-2, as the card's Notes say. If A-7c's sequencing refuses a second flip over an empty list, `wg_second_copy_refusal_answers_internal` fails at E5 with its own value and is re-cut at A-7c with `flip_refuses_open_list`.
- Verdict A-7a's NIT-1, the sentence "A page whose copy step failed is left as it was" in `Pool::write_guard`'s doc, belongs to the next card that edits `src/buf/pool.rs`, as the card's Notes say.
- A-4b's `mutate` change must keep row 2's old text once in `mutate`, since the script counts it, as the card's Notes say.

## Follow-ups

None.

Evidence, `~/.cache/nv3-review/gate-A-7a-F1/`:

- `gate.stdout` and `gate.stderr`, the fresh gate's output, with `03-gate-summary.txt`;
- `01-diff.patch` and `02-structure.txt`, the diff and its structural checks;
- `04-mut-run.out`, `05-mut-compiled.txt` and `06-mut-panics.txt`, the mutant run, and `mut/`, each row's diff, build log, run log and json;
- `07-probe.txt`, the gate's count and byte probe on an extract of the commit;
- `acc/`, Acceptance lines 2, 3 and 5 to 8 as run;
- `tools/`, the gate's scripts.
