Card: A-4a-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 01463704-8c66-4f14-aff6-89a28ffd906b (T3 Code review sub-agent, the confirming P gate for A-4a-C's rework, tier R; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, its amendments, nor the implementer's rework, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 7a6640506e7cafe449cd186bb4762236cdf15462
Mutants: each on its own fresh extract, named binaries, whole binaries: row 29 RESTART-GATE-BEFORE-PATH -> restart_releases_its_latches_before_its_gate; row 30 W4-SAFE-ON-A-LOCAL -> insert_marks_before_releasing_a_damaged_child; row 31 PLAN-NEW-CELL-LAST -> split_boundaries_every_page_size, split_orders_exhaustive; row 35 READER-PARENT-EARLY-RELEASE -> reader_holds_its_parent_against_a_split; row 38 O1-RESTARTPINNED-FIRST -> restart_drops_emptied_mapleaf (+ create_makes_empty_leaf_root, create_restarts_for_no_frame; the binary ends, test 0 s); row 2 SEP-NOT-UPDATED (card form) -> tree_model_exact (the walk), row_i_root_stable; row 36 COLDPAGE-NOT-KEPT (G42) -> writer_restarts_on_cold_child; row 37 W4-LPID0-ACCEPTED (G31) -> insert_refuses_a_cell_naming_lpid_zero; row 32 SP10 -> insert_refuses_a_leaf_that_does_not_decode; row 33 SG30 -> leaf_split_at_every_point; row 34 SG68 -> compact_refuses_one_byte_of_overlap | own: OWN1-W4-KEEPS-PARENT -> split_without_retained_ancestor_refused; OWN2-PASSED-ONE-EARLY -> writer_restarts_on_cold_child | first-gate sweep survivors, re-run: G44 PLAN-MARKS-IGNORED UNCAUGHT, G59 TAKEN-NOT-ADVANCED UNCAUGHT (both A-4a-C-F3, still open)
Followups: A-4a-C-F1, A-4a-C-F2, A-4a-C-F3

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `7a6640506e7cafe449cd186bb4762236cdf15462`.

- The previous verdict's three REWORK items are closed: R1 (`Op::restart` releases the path before `GateReleased` and before the gate), R2 (W4's safety test and L8 (1)'s `init_body` run on guards the context holds), R3 (`split_boundaries_every_page_size` at the first, middle and last position).
- Row 2 is now caught by `tree_model_exact` through the tall phase, which is deterministic and leaves the card's pinned generator parameters as they were.
- The carried follow-ups are delivered: A-4a-F1 (a), (b), (d); A-4a-B-F2 (G03); A-4a-B-F3 (O1 ends the binary and fails on its events). Every kill mutant I re-ran is caught.
- The scaffold's fresh gate passes (`GATE EXIT=0`). The trial merge with scaffold `cb65960e` is textually clean, and its tests pass (see "The trial merge").
- The card amendments are faithful to the code. I found no text that misstates it.
- No new defect. Two NITs. No new follow-up ID. A-4a-C-F1 stays open as before; A-4a-C-F2 and F3 are narrowed to what is still open.

## The gate run

The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through the shallow `--no-local` clone. The clone printed scaffold `cb65960e0a7b06d4f6784642a99bd2e79df3191a`, and neither file failed to extract. The run used `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-A-4a-C`. It ran from 12:13 to 12:36, at a host load of 5 to 55 on 16 CPUs (other sessions' work, and this gate's mutants).

```
fresh-gate: commit 7a6640506e7cafe449cd186bb4762236cdf15462
fresh-gate: base cb65960e0a7b06d4f6784642a99bd2e79df3191a
fresh-gate: checks passed (5111 files hashed in 1.66 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
STEP api-surface EXIT=0
GATE EXIT=0
```

- The literal last line was `GATE EXIT=0`, and the wrapper exited 0.
- stderr was empty.
- No known load row, zombie row or SIGTERM appeared, so nothing was re-run.
- The extract was removed afterwards.

The card has no `## Host smoke` section, so there was nothing to run on the host.

## Scope and limits

`git diff nucleus/v3-scaffold...7a664050 --stat` (merge base `9471e3ec`) lists 11 files, all on Touch only:
- `src/btree/{mod,op,plan,write}.rs`;
- `src/lib.rs`;
- `tests/btree_support/mod.rs`;
- `tests/btree_{split,model,spec}.rs`;
- `tests/btree_create.rs`, newly on Touch through the accepted ESCALATE;
- `verdicts/A-4a-C.md`, which is the previous verdict.

`read.rs`, `alloc.rs` and `check.rs` are unchanged. The worktree is clean.

- **Limit 7** holds. `btree_create.rs` changes only `Record::next`, which takes an `expected` predicate, `script`'s four calls, and the docs of those two.
- The diff's `src/` lines add no `unsafe`, `unwrap`, `expect`, `panic!`, `allow` or TODO.
- The rework's engine change is 3 hunks in `op.rs`, 2 in `write.rs`, and a one-character doc fix in `plan.rs`.

## The amendments to the card

I diffed `A-4a-C.card.pre-rw1.md` against the current card (sha256 6c3ec8d2…). Each amendment is faithful and sound:

- **Touch / Limit 7 / Acceptance line 9** (A-4a-B-F3, the accepted ESCALATE). The Touch entry, the limit's restriction to `Record::next` and `script`, and the scope line's added `-e` exclusion are consistent with one another and with the diff.
- **Limit 3.** It names `Ctl`'s restart budget as the second budget panic. That matches the code, where the budget is an `assert!`, so a panic. See NIT 1 for a third `panic!` the limit does not name.
- **Work 6, the rework's tests.** Each test exists, and each matches the card's description: fixture, hook point and pass condition. I checked `restart_releases_its_latches_before_its_gate`, `insert_marks_before_releasing_a_damaged_child`, `insert_refuses_a_leaf_that_does_not_decode`, `leaf_split_at_every_point`, `compact_refuses_one_byte_of_overlap`, `insert_refuses_a_cell_naming_lpid_zero` and `insert_refuses_an_unmapped_cold_child`.
  - The card's placement reason for the two direct page tests is accurate: `tests/page_format.rs` is not on Touch.
  - Its unreachability claim is the one the first gate measured.
- **Work 7, the tall phase.** The text matches the code: user keys 36..48 (`KEYS − TALL_KEYS`), `TALL_SPLITS = 12`, `TALL_INSERTS = 4_000`, the hook on `RootSplit { height_after: 3 }` and `PlanReady { height: 3 }`, and height 3 at the end. See "Row 2".
- **Work 8, the rework's tests.** I checked `reader_holds_its_parent_against_a_split`, `writer_restarts_on_cold_child`, `writer_drops_the_cold_pin_its_descent_passes` and `restart_drops_emptied_mapleaf`. Each matches its description, including the one-shot `Unpinned` pause and the fallback wait for T1's end when the reader's probe finds `P` free.
- **Mutant rows 29–38.** Each names a mutant that its named test kills (see the table). Row 31's parenthesis, "equivalent at the last position", is accurate: the R3 fix is what makes `split_boundaries_every_page_size` catch it.
- **RESULT items 3–4.** They are only extended to 38 rows and to the tall-phase counts.

## R1: closed

`Op::restart` (`op.rs:369-382`) now runs `self.path.clear()`, then `GateReleased`, then `self.gate = None`. That is §5.6 "Acquisition" ("releases it after its last latch") and the event's documented hold ("the gate and no latch"). The method's doc and the module's release-order invariant say the same.

`restart_releases_its_latches_before_its_gate` uses the first gate's probe A fixture. It asserts `[(false, Ok(true)), (true, Ok(true))]`: the root is free at the restart's `GateReleased` and at the end's. It also asserts one `NeedMapLeaf(1)` restart, not mutated. Row 29, the pre-rework order, fails it with `[(false, Ok(false)), (true, Ok(true))]` (btree_split.rs:1807).

**The caveat.** The hook pins the root with `Hold::nothing()` while T1 holds the gate shared. This is sound here:
- `Hold::gated` needs a `&GateHold`, which a tree hook cannot reach.
- The root is resident, so the pin neither loads nor waits.
- The one wait `Hold::nothing()` would permit that a gated hold would not, a wait for a pending flip, cannot arise: the test runs no flip.

The test would deadlock only in a fixture with a pending flip, which this one never has. This is not a finding.

## R2: closed

- **W4** (`write.rs:255-270`): `into_exclusive`, then `op.path.push(Held { .. })`, then `page::is_safe(&top(op)?.page)?`, then, if safe, `op.path.drain(..child_at)`. A refused header now finds the child in the context, so `fail_stop` marks before any release.
- **L8 (1)** (`write.rs:610-619`): the created page is pushed to `op.new_pages` before `page::init_body` runs on `last_mut()`.

I re-read every header read and every fallible call on a guard in `write.rs` and `op.rs`:
- W4's `page::header` and `inner_route` run on `top(op)`.
- The leaf step and the split read `op.path` and `op.new_pages` entries.
- `pin_mapleafs` and the restart's arms hold only pins, whose acquisition errors are the pool's own.
- The remaining local guard is the `Pin` consumed by `into_exclusive`. Its errors are `poison.check()`, which is already marked, and the pool's `own`, which marks itself, exactly as at A-4a-B. This is not this card's pattern.

No other path reads a header on a local guard.

`insert_marks_before_releasing_a_damaged_child` records `Some(DataCorrupted)` at `b`'s first `Unpinned`. Row 30, an `is_safe` read on the local before the push, fails it with `Some(None)` (btree_split.rs:1901).

**One own mutant on the new drain**, OWN1 (`drain(..child_at − 1)`, which keeps the parent latched), is caught by `split_without_retained_ancestor_refused`.

## R3: closed

`split_boundaries_every_page_size` runs families (A)–(D) at three positions:
- `Position` and `target(ps, position)`;
- `lands_at`, which asserts where the new cell lands;
- byte-exact free spaces computed from the test's own oracle.

Row 31, PLAN-NEW-CELL-LAST, fails it and `split_orders_exhaustive`.

## Row 2 through the tall phase

The first phase is unchanged: 64 cases, seed `0x0A4A_0005`, persistence off, 1 to 600 ops, the same weights, key space, store and checks. The tall phase follows it on the same tree and model. It inserts maximum cells of the 12 long groups at the counter's next ts, at positions from `Draw`, a xorshift64* generator. It runs until one root split to height 3 and 12 inserts since have each planned a split at height 3, at most 4,000 inserts. Then `check`, the walk against the oracle, `leak_check` and the root LPID all hold, and the height is 3.

**Determinism.**
- `Draw` is seeded only from the case's operation tags and their count.
- The proptest seed is fixed.
- The tree is single-threaded.

A failing case therefore replays from the seed alone, shrinks included: a shrunk case re-derives its own `Draw`.

**Soundness.**
- The first phase keeps its pinned parameters, so the phase runs beside them, not instead of them.
- The groups are drawn at random over 12 groups, so non-root parents take splits of children at varied positions, not only the right-most.
- `PlanReady { height: 3 }` fires once per attempt, but the phase counts inserts whose counter moved, so a restart cannot double-count.
- The implementer reports 29–75 tall inserts per case (`counts/tall.txt`), far under the cap. The gate's run of the binary that holds `tree_model_exact` took 25.8 s under load 40–55. I did not time it alone on this tip; the first gate measured 9.3 s alone before the tall phase.

Row 2 in the card's form, a non-root absorbing parent left without its change, now fails `tree_model_exact`: the walk misses the orphaned page's entries (btree_model.rs:277, the proptest's walk assertion, minimal case printed). It also fails `row_i_root_stable`.

## The carried follow-ups

- **A-4a-F1: delivered; closed.**
  - (a) SP10 is caught by `insert_refuses_a_leaf_that_does_not_decode` on my extract. The implementer reports SP11 caught by the same test; the fixture's value case drives it.
  - (b) SG30 is caught by `leaf_split_at_every_point` on my extract; the implementer reports SG31 likewise.
  - (c) was closed by the first gate.
  - (d) SG68 is caught by `compact_refuses_one_byte_of_overlap` on my extract.
- **A-4a-B-F2: delivered; closed.** Row 35, A-4a-B's G03, is caught by `reader_holds_its_parent_against_a_split` on my extract.
- **A-4a-B-F3: delivered; closed.** Row 38, O1-RESTARTPINNED-FIRST, now fails `restart_drops_emptied_mapleaf` on its record. The `--test btree_create` binary ends at once (rc 101, test 0 s), where at the first gate it was killed at 900 s. The change stays inside Limit 7.

## The optional items taken

- **A-4a-C-F2 (a): delivered.** On my extracts, G42 (row 36) and my OWN2 (the kept cold pin dropped one level early) fail `writer_restarts_on_cold_child`. The implementer reports G03, G05 and G53 caught by `writer_restarts_on_cold_child` and `writer_drops_the_cold_pin_its_descent_passes`, and G48 by the latter (`results/`).
- **A-4a-C-F2 (d): two of three delivered.** G31 (row 37) fails `insert_refuses_a_cell_naming_lpid_zero` on my extract. The implementer reports G30 failing `insert_refuses_an_unmapped_cold_child`. G29 (`Exists` at a creation accepted) is not addressed and stays open.
- **A-4a-C-F3 (a): delivered**, as "Row 2" shows.
- **Still open, re-run.** G44 (F3 (b)) and G59 (F3 (c)) still survive the three btree binaries, as expected.

## The trial merge with `cb65960e`

I cloned with `--no-local`, checked out `7a664050`, and ran `git merge --no-ff cb65960e`. The merge is textually clean: the scratch merge is `00e2ff4e`, with `lib.rs` auto-merged. The scaffold side since `9471e3ec` changes:
- `nucleus-sql`;
- `buf/` (acquire, evict, imagelist, mod, pool, reserve, step2, wb);
- `lib.rs`;
- the ck/fs/wb tests;
- `docs/C-2-binder.md`.

It does not change S-STORE.

On a `git archive` of the merge, with a copy of this tip's pristine target, `cargo test -q -p nucleus-store` exits 0: 40 test binaries, 411 passed, 0 failed (Acceptance line 1). The implementer reported 410. The count here sums every `test result` line, so the difference is in the counting, not a failure.

A first run under my 1500 s timeout stopped at host load 40–55. It had 358 passed and 0 failed so far, and was inside a buf binary whose race tests ran past 60 s. The full re-run above finished. The fresh gate's clippy, fmt and wasm32 steps already ran against the same scaffold, since its base is `cb65960e`.

No rebase is needed for a merge.

## The hangs (row 9, C09, G11)

- **G11** (RESTART-PATH-KEPT) is an engine self-deadlock. The retry re-latches a page its own thread still holds.
- **C09** (ALLOC-NEW-MAPLEAF-IN-PLACE) first fails its named test, `t_alloc_restart_progress_no_free`. It then deadlocks `t_split_reserve_order` against the controller's pending flip.

Both hangs are inside the engine's locks. No event sequence a script can read distinguishes them from a slow thread, so only a timeout could turn them into failures, and the card's limits forbid timing words in tests. A-4a-B-F3 was different: there the script itself waited for an event that a wrong order never sent, and the record could see it. Here the outer timeout of the runner and of the gate is the right detector, and C09 is caught before it hangs. **No follow-up is needed.**

## NITs

- NIT 1: `btree_spec.rs:1418` (`t_height_bound`'s match arm, `other => panic!("insert {i}: {other:?}")`) is a third `panic!`, beside the two budgets Limit 3 names. It is a failed assertion in effect, and it predates the rework (`c4db65f1`); the first gate missed it.
- NIT 2: Mutant row 36's "Must fail" lists `writer_restarts_on_cold_child` for "the first four", but the implementer's run shows PASSED-NEVER and W4-PASSED-OFF also fail `writer_drops_the_cold_pin_its_descent_passes`. That is more coverage than the card claims, not less.

## Follow-ups

**A-4a-C-F1** (a spec reading, for P or the owner; unchanged, **open**). §5.6 bounds an allocation to at most one restart when nothing runs concurrently and its path does not change. A-3c's `buf/lpids.rs` L1 counts the LPIDs from `next_lpid` on as free only under the held MapLeaf that covers `next_lpid`, so a split straddling into a following empty MapLeaf restarts twice. `t_split_reserve_order`'s parent-split variant pins that reading. The ruling either widens L1 or restates the bound, and the variant changes with it. See the first verdict (a6007804) for the full text.

**A-4a-C-F2** (tests only, tier R; for A-4a-D or A-4a-E). **Partly delivered; open for:**
- (b) L6's `NoFrame` restart (G04, G27, G47, G61);
- (c) a retry's release of a kept dirty-MapLeaf pin that no planned page needs (G02);
- (d) `Exists` at a creation (G29) only;
- (e) A2's pin drop after `Taken` (G28).

(a) and the G30 and G31 parts of (d) are delivered by this rework. Each open item's test is as the first verdict describes it.

**A-4a-C-F3** (tests only; for A-4a-E or the next `btree` test card). **Partly delivered; open for:**
- (b) Work 5.1's pinned edges: G12, G13, G14, G15, G16, G18, G19, and G44 (re-run: still survives);
- (c) cascades through two non-root levels: G59 (re-run: still survives) and G60;
- (d) for A-4b, a parent with a hole (G01).

(a) is delivered by the tall phase.

## Mutants

Each mutant ran on its own fresh `git archive 7a664050 nucleus/v3 nucleus/v2 | tar -x -m` extract, with a copy of a pristine target built from this tip. Each ran whole binaries with `--no-fail-fast` under a 900 s timeout, at most 5 at once. Every extract was deleted afterwards. The definitions are in `~/.cache/nv3-review/gate-A-4a-C-c2/tools/mutants.py`.

| mutant | binaries | result | failing test, line |
|---|---|---|---|
| row 29 RESTART-GATE-BEFORE-PATH | btree_split | caught | `restart_releases_its_latches_before_its_gate` (btree_split.rs:1807, `[(false, Ok(false)), (true, Ok(true))]`) |
| row 30 W4-SAFE-ON-A-LOCAL | btree_split | caught | `insert_marks_before_releasing_a_damaged_child` (btree_split.rs:1901, `Some(None)`) |
| row 31 PLAN-NEW-CELL-LAST | btree_split | caught | `split_boundaries_every_page_size`, `split_orders_exhaustive` |
| row 35 READER-PARENT-EARLY-RELEASE | btree_spec | caught | `reader_holds_its_parent_against_a_split` |
| row 38 O1-RESTARTPINNED-FIRST | btree_create | caught; the binary ends (0 s) | `restart_drops_emptied_mapleaf`, `create_makes_empty_leaf_root`, `create_restarts_for_no_frame` |
| row 2 SEP-NOT-UPDATED (card form) | btree_model | caught | `tree_model_exact` (the walk, btree_model.rs:277), `row_i_root_stable` (btree_model.rs:647) |
| row 36 COLDPAGE-NOT-KEPT (G42) | btree_spec | caught | `writer_restarts_on_cold_child` (the restart budget: a fifth restart) |
| row 37 W4-LPID0-ACCEPTED (G31) | btree_split | caught | `insert_refuses_a_cell_naming_lpid_zero` |
| row 32 SP10 | btree_split | caught | `insert_refuses_a_leaf_that_does_not_decode` |
| row 33 SG30 | btree_split | caught | `leaf_split_at_every_point` |
| row 34 SG68 | btree_split | caught | `compact_refuses_one_byte_of_overlap` |
| OWN1 W4-KEEPS-PARENT (the new drain keeps one ancestor) | all six btree | caught | `split_without_retained_ancestor_refused` |
| OWN2 PASSED-ONE-EARLY (`cold.depth <= depth + 1`) | btree_spec | caught | `writer_restarts_on_cold_child` (btree_spec.rs:1792, `("unpin", Ok(true))`) |
| G44 PLAN-MARKS-IGNORED (first gate's survivor) | spec, model, split | UNCAUGHT | A-4a-C-F3 (b), open |
| G59 TAKEN-NOT-ADVANCED (first gate's survivor) | spec, model, split | UNCAUGHT | A-4a-C-F3 (c), open |

The other card rows (1–28, SP11, SG31, G03, G05, G30, G48, G53) were not re-run by this gate. The implementer's batch (`impl-A-4a-C-rw1/batch-final.txt`) reports 51 caught, 0 UNCAUGHT and 2 inherent timeouts (C09's full binary and G11). The engine change since the first gate's full run of rows 1–28 is R1's reorder and R2's push-before-test, neither of which those rows touch.
