Card: A-4c-B-F2
Class: test
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent, Claude session ebf117a2-613c-4151-8f01-8718bc74388f (Opus 5.6), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 0424b2f67d75dc5e20a18f56b8bf1527eecef16f
Mutants: FRAME-ESCAPES -> row_i_latch_writers, t_latch_scope_two_leaves | FRAME-ESCAPES-SPLIT -> row_i_latch_paths, row_i_latch_writers | RESERVE-SILENT -> row_reservations_are_seen, t_latch_scope_floor | RESERVE-END-SILENT -> row_i_latch_paths, row_i_latch_writers, row_reservations_are_seen | RESERVE-TAKEN-SILENT -> row_reservations_are_seen and 6 more | RULE-WITHOUT-FRAMES survives, as the card says it must | the gate's own: LEAK-IN-MAPLEAF-STEP -> row_i_latch_paths | LEAK-AT-CREATE-RESTART -> row_reservations_are_seen, t_latch_scope_two_leaves | LEAK-IN-LOAD-MISS -> double_miss_one_frame (buf_race, not this card's) | LEAK-AT-DAMAGE -> UNCAUGHT (A-4c-B-F2-F1) | LEAK-AT-RESTART -> UNCAUGHT (A-4c-B-F2-F1)
Followups: A-4c-B-F2-F1

## Verdict in brief

The probe hears of every reservation and of its end, and the rule is right and strong enough to see a leaked frame wherever a test asks it. On two error paths of a split no test asks: one is run and not judged, the other is never run. The product is right on both by reading. I judged only the difference to 14d87031.

## Gate run (test machine)

`fresh-gate.sh` run on a test machine by `vm-gate`, with `--base` by hash.
`fresh-gate: commit 0424b2f67d75dc5e20a18f56b8bf1527eecef16f`, `fresh-gate: base 14d87031acef2f07f5d7a8dc6a24b9d4da5c0ac4`, `fresh-gate: checks passed (5310 files hashed in 2.92 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 125 of 125 ok in 956 s`, every step EXIT=0, `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`.
This was the second run. The first gave no result: `nucleus-store/test/btree_harness: died by signal 9`, `GATE EXIT=1`, `vm-gate: NO RESULT: the machine ran out of memory (0 -> 1 kills)`, `vm-rc=97`; its other 124 entries and all other steps passed. The rules allow one repeat, on the same commit. My laptop run never left its queue; I stopped it.

## 1. The two points

- **Complete.** `FrameReservation` is made by a struct literal in `reserved` only, and leaves through `consume` or `Drop` only: `src/` has no other `ManuallyDrop` or `forget` of one. `reserved` has two callers, A1 of `acquire` and `remove_victim`; in both nothing can fail between the table's `Reserved` state and the report. The epoch reserve's frames are taken without a `FrameReservation`, as ruling 3 says.
- **Error paths and drops** go through the same `Drop`: a mark found after the acquisition, a refused `create`, a load that finds its page there, `fail_stop`'s drop of the operation.
- **Order.** `Drop` reports before the frame goes back, so no other thread can be told of the frame first. `consume` reports after the page table has the frame, which no longer is free then. If the release fails, the frame stays `Reserved` though the end was reported; the store is poisoned by then.
- **Without `test-hooks`** `Pool::probe` has an empty body, and nothing else was added to a path. The two names stay in the enum, like every other point. That build and the one for wasm32: exit 0. I did not compare machine code.

## 2. The rule

S-STORE §5.4 counts a reservation's pages for one gated operation, so none may outlive its call. A restart keeps them while it waits, so a yield or a wait with frames held is no violation, and the rule leaves both alone. Calls that hand a reservation out by design (`reserve`, `create`'s `Exists` and `Loading`) are the pool's own, and the one test that uses them on a tracked thread states its count. R-1-memory says nothing against it. The count is exact, so a leaked frame is not hidden by the test's own.

## 3. What the rule is not asked

I leaked a reservation at five places.
- **LEAK-AT-DAMAGE**: the split that finds a live page under its new LPID (XX001). `t_poison_before_unlatch_reader` runs it (a panic put there fails that test), but only its reader calls `returned`, not the failing writer. 13 suites beside `latch_scope` pass too. The store is stopped by then, so the lost frame harms nobody.
- **LEAK-AT-RESTART**: a split that has some of its frames, finds no more and restarts. No test of `latch_scope` gets there with a frame in hand (a panic there fires in none), and the 13 suites pass with the leak. Here the store goes on, so this is the one that would cost frames.

## 4. Mutants

In the header. All on test machines (`vm-rc=0`), on an extract of the commit; the unchanged tree there: `latch_scope` 9 passed, 0 failed. A first run of the wider checks was void through an error in my script and was repeated. The 13 suites: btree_floor, btree_restart, btree_split, btree_race, btree_harness, btree_create, buf_race, buf_pin, buf_model, faults, ck_race, wb_race, wb_floor.

## 5. Scope

Four files, all in Touch only. One line of an existing test changes, as limit 2 says.

## Follow-ups

PRE-RELEASE **A-4c-B-F2-F1** (class test, tier P; the product is right today). *Two error paths of a split are not asked for their frames.* (a) `t_poison_before_unlatch_reader`: the failing writer's thread calls `tracker.returned(0)` after its insert. Mutant LEAK-AT-DAMAGE: `split`'s `Exists` arm forgets `res`. (b) A fixture in which a split wants two frames or more, gets one and finds no other, restarts and ends; then `returned(0)`. Mutant LEAK-AT-RESTART: L6 forgets one reserved frame before `op.restart(events, Cause::NoFrame)`. Exact edits: `~/.cache/nv3-review/gate-A-4c-B-F2/mut.py`.

## Not run

Miri, the sanitizers, the tests executed on wasm32, macOS; the two uncaught mutants against the crate's remaining suites; the Acceptance lines through `run_card`; the tree on a scaffold that holds more than the Base.
