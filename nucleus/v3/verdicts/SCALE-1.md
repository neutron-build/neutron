Card: SCALE-1
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent (Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor any commit of the branch
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: e8dcb794c93aa7f67818d7283a9e10dd6a2b57a8
Mutants: each on a fresh `git archive` extract, anchors asserted unique. Card: SLOT-NO-RANGE, SLOT-BELOW-AREA, SLOT-PAST-PAGE, LEAF-LEN-UNCHECKED, INNER-LEN-UNCHECKED -> body_answers_as_the_probe_by_probe_reader | PARSE-UNCHECKED -> all five of page_body | HEADER-KEPT-ACROSS-RESTART -> header_damage_while_unlatched_is_seen, seek_ends_under_no_bound | SLOT-REPARSES -> one_parse_for_each_page_visit, seek_ends_under_no_bound | BOUND-OUTERMOST, BOUND-RIGHTMOST-CLEARS, SEEK-BOUND-EXCLUSIVE -> get_seek_on_built_trees, one_parse_for_each_page_visit, seek_ends_under_no_bound | BOUND-NOT-STARTED, BOUND-STARTED-ONCE (new) -> seek_ends_under_no_bound | GET-ANSWERS-THE-NEXT -> get_seek_on_built_trees. Gate's own: section 5; two UNCAUGHT, both in checks older than the card (SCALE-1-F1)
Followups: SCALE-1-F1

## Verdict in brief

No defect found. On damaged pages, damaged trees, every edge and trees that change between two descents, base and tip gave the same answers and the same error texts. A lookup parses each page once, and `get` allocates nothing but its answer. One tests-only follow-up, for two old checks that no test guards.

## Gate run

`fresh-gate.sh` and `git-env.sh` of scaffold 9169ad1f919eb03a84809229b74e0059dbf9f6ef, extracted by a shallow `--no-local` clone. `fresh-gate: commit e8dcb794c93aa7f67818d7283a9e10dd6a2b57a8`, `fresh-gate: base 9169ad1f919eb03a84809229b74e0059dbf9f6ef`, `fresh-gate: checks passed (5275 files hashed in 5.26 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`. `run-tests: 119 of 119 ok in 1275 s`; every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Stderr held one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`.

**The merge.** Clean in text with 9169ad1f and with 288067ce (`git merge-tree`), to which the scaffold moved during this gate. In meaning: since the card's base the store changed in `sweep.rs`, `btree/mod.rs` (a doc) and `wal/`, none of which touches a reader the card changed; 9169ad1f to 288067ce changes no file of the crate, only two specs and a verdict. On the tree merged with 9169ad1f: clippy `-D warnings` clean, and `page_body`, `btree_read`, `btree_space`, `btree_delete`, `btree_edges`, `btree_prune`, `btree_restart`, `wal_leaf` green.

## 1. The checks that moved

- **By reading.** `header()` is unchanged but for the test counter. What `Body::parse` asks once depends on bytes 0..44 and the length alone, which the borrow freezes. The index, the slot's place and the cell's length sum are still asked at every read, before a cell byte is served. The moved bodies are moves.
- **Own comparison**, own seeds, 13 kinds of damage aimed by the page's own fields (header fields at boundary values, slot offsets and lengths at the edges of the area, swapped slots, compensated `klen`/`vlen`, short pages and pages of a smaller legal size, noise). 60,000 pages of 4 to 64 KiB with holes and long keys, through every reader and nine page writers, each writer's bytes compared too: identical, no panic, every refusal text of the header, slot and cell checks seen, most of them thousands of times.
- **Trees.** 6,000 damaged trees of height 1 to 3 (children exchanged for other pages of the tree included): 60 reads each, `check`, and inserts, deletes or packs on the 5,622 whose child lists still stood; answers, poison class and page checksums identical.
- **A gap in the implementer's comparison, now closed.** Its tree inserts carried 700-byte values, past `V_INLINE` at 4 KiB: 1,290 of 1,297 lines hold that refusal, so they never reached the tree. My first run had the same fault at 4 KiB; the run counted here has values that fit.

## 2. Lifetime

Every site was read. `read.rs` `level`: `body` borrows `g`, and `drop(g)` compiles only because no use follows; `nslots` and the child id are used under `g`. `write.rs` `descend`: the block ends with two integers. `leaf_step` L1: every path out of the borrow returns; L2 and L3 read the page anew. `leaf_cells` (`write.rs`) lends cells that keep the page borrowed; those of `plan.rs` and `pack.rs` own theirs, as `separator_change`, `inner_cells` and `parent_after_merge` do. In `page.rs`, `compact` and `inner_split` copy the `Header` out of the `Body` and change the page after; both did so at base, and use only numbers that describe the page before the change. No other `Header` outlives its `Body`. `Bound` crosses latches on purpose: it holds copied bytes and says nothing about a page.

## 3. The bound

- 150 random trees at all five page sizes, half with pages going cold, empty leaves among them; from every key, its neighbours, its prefix and upper, the empty and the largest string (57,920 pairs of `seek_ge` and `get`), against a `BTreeMap`: right, and base equal to tip.
- **Changing trees.** Another thread inserts, deletes, splits and packs each time the reader has just pinned the root and holds no latch: 15,000 reads, 1,622 over more than one descent, 1,486 of those with a change in between. No entry present throughout was passed over, no answer was absent from the final state, `check` is clean after each of the 60 trees, base equal to tip.
- **The implementer's claim about `start` holds.** A stale bound can stay only if the later attempt goes down right-most children all the way, and then its leaf has shown that nothing at or after `from` exists. The stale key comes from the same call of `once`, so it is above `from`: one more descent from there, and progress is still strict. That covers a `start` before the retry loop only; with no `start` at all the old `from` comes back through the swap and the seek never ends, which BOUND-NOT-STARTED shows.
- After the swap `bound.key` holds the old `from`, and `start` runs before anything looks at it. On damage too a seek ends, since a chosen separator is always above the key: the longest took 28 pins.

## 4. The doc tests

With `Body` made to own its bytes (D-BODY-OWNS) the `compile_fail` test fails; with the conflict taken out of its text (D-NO-CONFLICT) too; with the twin's lines in the wrong order (D-TWIN-BROKEN) the twin fails. The crate prints one result line of two tests, and the gate counted it (`117/119 doc-tests: ok`). Without `standalone_crate` on the twin the crate prints **two** lines, which `doc_check` refuses.

## 5. Own mutants

Caught: a search without its kind check (`leaf_find`, `inner_route`), an equal key routed left, `tighten` that appends, the bound of the last cell, a reader's route error without its page, L1 comparing the cell before, the last cell dropped in `leaf_cells` of `write.rs`, `plan.rs` and `pack.rs` and in `separator_change`, the merged cell under the left separator. The swap that keeps the old `from` hangs `btree_read` until the time limit, so the gate would be red.
UNCAUGHT: `leaf_split` without its kind check (`page_body`, `page_format`), and the writer's route error without its page (`btree_edges`, `btree_delete`, `btree_prune`, `btree_restart`, `btree_split`). Both checks are the base's, moved unchanged; my comparison sees the first.

## 6. Counts

4,000 lookups, 8 KiB pages, 100 leaves of 40; base carried the tip's counter.

| | base parses | tip parses | base allocations | tip allocations |
|---|---|---|---|---|
| `get`, height 2 | 80,600 | 8,000 | 11,960 | 8,000 |
| `get`, height 3 | 95,400 | 12,000 | 15,200 | 8,000 |
| `seek_ge`, height 2 | 80,600 | 8,000 | 15,960 | 15,960 |
| `seek_ge`, height 3 | 95,400 | 12,000 | 19,200 | 16,200 |
| 99 seeks over a leaf's end, height 3 | 4,537 | 594 | 655 | 402 |

`get`'s two allocations are the key and value it answers. A `seek_ge` still copies `from` and fills one buffer.
Instructions, by single-stepping release builds with `test-hooks`, 50 warm lookups each, one run: `get` 13,642 to 7,643 at height 2 and 17,429 to 10,356 at height 3; `seek_ge` 13,803 to 8,126 and 17,589 to 10,956. No time was measured.

## 7. Scope and Acceptance

Six files, all in Touch only. No `unsafe`, `allow`, dependency, environment read, `docs/` edit or changed test; the counter exists only under `test` and `test-hooks`. Acceptance: 1 and 7 in the fresh gate; 2 (`5 passed; 0 failed`), 3, 4 (`wasm32 build: ok`), 5 (`read path: one parse`), 6 (`scope: ok`) run by hand. `check-api-surface.sh`: `59 file(s) clean`, also in the gate with its self-test (235 cases, 0 failed).
NIT: both commits end with `Co-Authored-By: Claude Code`, not the trailer of the machine rules.

## For later cards

- **A-5-B, A-5-C.** Their prototypes conflict with this tip in two places each: `page.rs` where `leaf_patch_tail` stands beside the old `leaf_cell`, and L1 of `leaf_step`. `leaf_patch_tail` reads through one `Body`, keeps offsets only, and writes after the `Body` has ended; whoever reads the leaf after it parses again. In L1 nothing borrowed from the leaf may live past `release_above_child(op)` or the chain's compare: keep the slot index and an owned reference, never a `Body` or a copied `Header`.
- **Any card that adds a doc test to nucleus-store** marks it `standalone_crate` or `compile_fail`, or the gate is red.
- **SCALE-2B.** `Body` needs plain `&[u8]` under a guard; it adds no pin and holds none. The hook in `seek_ends_under_no_bound` ends an endless seek by counting `HookPoint::Pinned`: a fast pin that does not fire it turns that failure into a hang. Reads without a latch could not use `Body`: its proof is the borrow.

## Follow-ups

**SCALE-1-F1** (tests only; before SCALE-3B, which writes a second writer's descent; any earlier card that edits `page_format.rs` or `btree_split.rs` may take it). *Two refusals no test guards, both older than this card.* (a) `leaf_split` and `leaf_split_at` on an Inner page and `inner_split` on a Leaf answer `Corrupt` with their own text and leave both pages as they were. (b) An insert and a delete that meet a damaged cell while routing name the page. Mutants: the kind check removed from `leaf_cells_with_pending`; `damaged(named, ..)` removed from `descend`'s `inner_route`.

## Not run

The gate on scaffold 288067ce; the whole crate on the merged tree; wasm32 execution; Miri; shuttle schedules of my own; `sweep_step` on damaged trees; any timing; writers' instruction counts.
