Card: A-3c-C-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 00367491-6ec8-43a4-842a-9d0e3011a1cc (T3 Code review sub-agent, the independent confirming P gate for A-3c-C-C's rework, tier R; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; this agent wrote neither the card, its amendment RW-1 or the implementer's two Old/New changes, the rework commits, nor the REWORK verdict 6ed80bc2, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 231a9b40659ab29ae23becc2436de2e8937a03f8
Mutants: each on a fresh `git archive | tar -x -m` extract with nucleus/v2 beside it and a copied pristine target with nucleus-store's artifacts deleted, named binary only: probes P1+P2 on the unmodified tip -> pass (P1 2/2, P2 5/5); 22 DRAIN-STOPS-AT-HOLE -> drain_waits_for_inflight_victim 3/3; 23 STARTED-BEFORE-DRAIN -> drain_waits_for_inflight_victim 3/3; SM03 -> drain_waits_for_inflight_victim 3/3; SM04 -> drain_waits_for_inflight_victim 8/8; SI08 -> drain_waits_for_inflight_victim 3/3; SR08 -> data_phase_unlinks_middle_copy; SS13 (F1 b) -> recheck_reserve_look 2/2; SL05 (F1 a) -> record_at_leaf_edges; SS15 (F2 livelock) -> ck_map, 6 tests fail on the step budget in 4.0 s, no timeout | gate's own: G-A start_map never called -> e6_after_map_built; G-C start_map before the drain loop -> drain_waits_for_inflight_victim 3/3; G-B the drain skips reserve frames -> UNCAUGHT (ck_map, ck_race, ck_unit; F4) | F2 margin: M4_BUDGET 4 on the correct build -> ck_map 10/10 pass; M4_BUDGET 3 -> fails 2/2 (a correct MapLeaf makes exactly 4 looks)
Followups: A-3c-C-C-F3, A-3c-C-C-F4

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `231a9b40659ab29ae23becc2436de2e8937a03f8`.

- **The base and the scaffold.** The base is `c4bc6013`. The fresh gate ran against scaffold `b40c8fc9`. Pass 214 (C-2c) landed during the gate, so the scaffold is now `f363f8f7`. `b40c8fc9..f363f8f7` touches only `crates/nucleus-sql` and `verdicts/C-2c.md`, and leaves `scripts/` unchanged. `git merge-tree --write-tree nucleus/v3-scaffold 231a9b40` is clean (tree `66984d0f…`).
- **The fresh gate passes.** `GATE EXIT=0`; there are 89 `test result:` lines, all `ok`.
- **RW-1 is closed.** The drain visits every entry. `map_started` is set by `start_map()` after the drain. The gate's probes P1 and P2 now pass on the unmodified tip, and 9.17 catches rows 22 and 23, SM03, SM04 (8 runs of 8) and SI08.
- **RW-2 is closed.** SR08 is caught again at `ck_unit.rs:2457`.
- **F1 and F2 are delivered.** F1's eight tests test what they claim. F2's budget is a count and changes no assertion. A correct build reaches 4 looks at most, and the bound is 8.
- **One new gap, F4.** The drain's reserve-frame branch, a claim in flight at M0, is exercised by no test.

## 1. The gate run

- **The extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id is `b40c8fc931b24dde1ffc126ddc91bd48aa6b3356`. Neither file failed to extract, and `$fg` was removed afterwards.
- **The command.** It ran under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-C`, on the full tip id. The gate's mutant builds ran beside it.
- **The output.** stdout, except for the test lines; stderr was empty:
```
fresh-gate: commit 231a9b40659ab29ae23becc2436de2e8937a03f8
fresh-gate: base b40c8fc931b24dde1ffc126ddc91bd48aa6b3356
fresh-gate: checks passed (5113 files hashed in 2.52 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
advisories ok, bans ok, licenses ok, sources ok
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
api-surface: no files in scope
STEP api-surface EXIT=0
GATE EXIT=0
```
- **Load rows.** No FAST-TRACK §3 load row appeared, and nothing was re-run.
- **Host smoke.** The card has no `## Host smoke` section, so there was nothing to run.
- **Rule 8.** No added line names `systemd`, `/run/user` or a bus socket, or starts a process.

## 2. Scope

- `git diff nucleus/v3-scaffold...231a9b40 --stat` lists the same 16 code and test files as the previous verdict, plus that verdict's own file. All are inside Touch only.
- The rework, `6ed80bc2..231a9b40`, touches only `src/buf/imagelist.rs`, `src/buf/step2.rs`, `tests/ck_map.rs` and `tests/ck_unit.rs`.
- No added `src` line has `unwrap`, `expect`, `panic!`, `unsafe` or debug output.
- The worktree is clean at the tip.

## 3. The card amendments

**RW-1, by the orchestrator, before the rework.** It is faithful to S-STORE 7.27 §13 step 2, which says the map phase "waits on each such write's latched frame, holding no latch, so the list is complete when it starts, and an append for a page other than a map page after it has started is an engine invariant violation".
- Work 2's `begin_map_phase` only copies the register.
- `start_map()` sets `map_started` once M0's drain is done.
- M0 skips an empty entry and does not end there.
- Test 9.17 and rows 22 and 23 are what verdict 6ed80bc2 §3 required.
- It is sound. After the data phase, no new epoch-`k` LPID write can begin: D1 left no dirty frame of content epoch `≤ k` that is not in flight, and D2 left no LPID copy. So the only LPID appends the later start admits are those of writes the drain waits for, and §13 requires those to be accepted.
- The `taken` rule is unchanged during the drain. Before RW-1, `taken_to` was 0 there, so `taken` answered `false` either way.

**The implementer's first change: 9.17 releases B at C's `LatchQueued`.** This is faithful. The spec's wait is on the *latched* frame. Releasing B at the drain's report let SM04 (pin without latch) pass by chance, in 1 run of 3. Releasing it at the queueing ties the test to the wait itself. The gate measured SM04 failing 8 runs of 8.

**The implementer's second change: Limit 3 admits F2's step-budget guard "which changes no assertion".** This is sound, and the gate checked it (§6). The guard adds only a panic past a count, and every pre-existing assertion is intact.

## 4. RW-1 and RW-2

**The code.**
- `step2.rs`: `for f in buffers.register().iter().flatten()`, then `wb.list.start_map(..)` after the loop.
- `imagelist.rs`: `begin_map_phase` no longer sets `map_started`. `start_map` refuses with `Internal` when the list is open for no image.
- The register copy and `in_flight` are both `threads + 1` entries. `begin_map_phase` refuses a shorter buffer, so the loop never reads a stale tail.

**The probes.** The gate's P1 and P2 (`~/.cache/nv3-review/gate-A-3c-C-C/tools/probe_drain.rs`) pass on the unmodified tip: P1 2 runs of 2, P2 5 runs of 5.

**9.17, `drain_waits_for_inflight_victim`.**
- P1 is the register-hole case: exactly one `MapDrainWait`, on frame 8.
- P2 asserts, in order:
  - A ends and the register holds one write;
  - C's events are `MapPhaseStarted`, then `MapDrainWait(f_B)`, then `LatchQueued(Lpid 6, f_B)`;
  - B returns `Ok`;
  - C builds image 1;
  - S2 gives page 6 `0x86`;
  - nothing is poisoned.
- This is the card's 9.17 as amended. Every party is released and joined on every path.

**RW-2.** `data_phase_unlinks_middle_copy` now checks the copies' list between D2 and the map phase:
- the reserve state;
- the claim takes index 3 exactly;
- the claim's record, at content epoch 1, verifies;
- a second claim meets nothing;
- after `step2_map`, the record's slot is released.

SR08 fails it at `ck_unit.rs:2457` ("the copies' list is whole after the data phase").

## 5. The F1 tests

Each test was read against its sweep mutant's mechanism:

- **(a) `record_at_leaf_edges`.** LPIDs 8 and 11, the first and last of MapLeaf 2, are listed, applied and read back. The gate's SL05 is caught.
- **(b) `recheck_reserve_look`.** X's copy is claimed by no one, and C must take it (page 1 reads `0xB1`, and no copy is left). The gate's SS13 is caught 2 runs of 2.
- **(c) `e6_after_map_built`.** The pause is at M5's `MapBuilt`. X's E6 must free the record slot at once, and image 1 keeps page 9 at `0x42`.
- **(d) `null_base_order`.** Y is released at whichever comes first: `MapRecheckLooked`, `LatchQueued`, or MapLeaf 4's `MapBuilt` as a fallback. The test requires the queueing. A list-first build fires `MapRecheckLooked` first and fails.
- **(e) `damaged_source_slot`.** It requires XX001 (`Corrupt` and `DataCorrupted`) and a poison of that class.
- **(f) `get_tail_after_sort`.** The sorted prefix is checked to be non-empty at C's first look, so Y's record lands in the tail.
- **(g) `copy_predicate_two_images`.** The MapLeaf is at content epoch 1 in epoch 3, with `last_built = 2`, and the predicate must answer `false`.
- **(h) `full_level_two_root`.** There are 63 LPIDs, 21 map pages, and an image ref on each of the root's four children.

The implementer's selected sweep (`impl-A-3c-C-C-rw1/results-sweep-sel.jsonl`) reports all 14 F1 forms caught, plus SW01. The gate re-ran two of them on its own extracts (SS13, SL05), and both were caught.

## 6. F2, the M4 step budget

- **It is a count, not a clock.** `m4_budget` counts `MapSourceFrame` and `MapSourceSlot` firings per `PageKey` in a `HashMap`, one per installed hook. It asserts `n <= 8`, then calls the inner hook. No time is read.
- **Coverage.** It wraps every hook `ck_map` installs: 11 race installations, plus `checkpoint()` for the 39 single-threaded calls.
- **No assertion changes.** The only addition is the panic.
- **It cannot be hit by a correct build.**
  - Single-threaded, M4 makes at most 4 looks: frame, copy again, frame, slot.
  - Each race test installs a hook around exactly one checkpoint, and its controller places a bounded number of foreign events.
  - The gate measured this: with `M4_BUDGET = 4` the correct build passes all of `ck_map` 10 runs of 10, and with 3 it fails, at "MapLeaf(0) made 4 source looks". So 4 is the real maximum, and 8 is twice it.
- **The wrapped race tests.** The budget fires before the inner (`Pauser`) hook, at points where C holds no latch, so a panic there cannot deadlock a paused peer. Under SS15 the whole `ck_map` binary ended in 4.0 s with 6 failures, among them the race tests `recheck_order`, `recheck_sees_record`, `null_base_rechecked`, `null_base_order` and `get_tail_after_sort`. Nothing hung.
- **The implementer's evidence.** SS12 and SS25 are also caught by the budget.

## 7. Mutants

| Form | Result |
|---|---|
| P1+P2 probes, unmodified tip | pass (2/2, 5/5) |
| 22 DRAIN-STOPS-AT-HOLE (`map_while`) | caught: 9.17 3/3 (P1) |
| 23 STARTED-BEFORE-DRAIN | caught: 9.17 3/3 (P2: B's append refused, XX000) |
| SM03 the drain waits on nothing | caught: 9.17 3/3 |
| SM04 pin without latch | caught: 9.17 8/8 |
| SI08 the register not copied | caught: 9.17 3/3 |
| SR08 (A-3c-C-B) | caught: `data_phase_unlinks_middle_copy` |
| SS13 (F1 b) | caught: `recheck_reserve_look` 2/2 |
| SL05 (F1 a) | caught: `record_at_leaf_edges` |
| SS15 (F2 livelock) | caught: `ck_map`, budget panic, 6 tests, 4.0 s, no timeout |
| G-A own: `start_map` never called | caught: `e6_after_map_built` |
| G-C own: `start_map` before the drain loop | caught: 9.17 3/3 |
| G-B own: the drain skips reserve frames | **UNCAUGHT**: `ck_map`, `ck_race`, `ck_unit` (F4) |

The extracts and targets were deleted after each run. Only the `result.json` files and logs remain, under `~/.cache/nv3-review/gate-A-3c-C-C-c2/mut/runs/`.

## 8. Follow-up status

- **A-3c-C-C-F1: closed** by this rework (§5).
- **A-3c-C-C-F2: closed** by this rework (§6).
- **A-3c-C-C-F3: open**, for A-3c-C-D or A-3c-C-E, unchanged. These are the contention-only orders SS04, SS06, SS07, SS11, SS17, SE01 and SG02.
- **A-3c-C-C-F4: new.** See below.
- **A-3c-C-B-F4: delivered** on this branch (verdict 6ed80bc2 §8). It closes when A-3c-C-C merges. The rework did not touch `fs_race.rs`.

## 9. NITs

- NIT-1: The `M4_BUDGET` doc cites "S-STORE §15 'The step budget'", and S-STORE 7.27 has no such heading. The model is A-3b-0's `hook_sweep_budget`, which the doc also names.
- NIT-2: In 9.17 under row 22, P1 fails first, so P2's `0x16` read-back is not reached. P2 alone also catches row 22 (verdict 6ed80bc2 §3 (a)), so this is not a gap.

## 10. Follow-ups

- **A-3c-C-C-F4: the drain's reserve-frame branch is untested.**
  - M0's branch for a reserve frame latches the frame, waiting for a claim in flight at the drain, then releases it. The gate's G-B (`continue` on a reserve frame) survives `ck_map`, `ck_race` and `ck_unit`.
  - §13 step 2 names a claim (§5.6) among the writes the drain waits for. An LPID copy's claim still in flight at M0, registered and holding the copy's latch before its append, would otherwise append after `start_map` and be refused (XX000), or be missing from M5's records.
  - The fix is a test in 9.17's form:
    - a claim of an LPID copy paused at `ClaimWritten` across the data phase's end;
    - C's drain must report `MapDrainWait` and then `LatchQueued` on the reserve frame;
    - the claim's append is accepted;
    - S2 reads the page's post-flip marker.
  - If such a claim cannot be in flight at M0 (D2's handling of a `Claiming` LPID copy), the follow-up instead records why, and turns G-B into an equivalent.
  - Owner: A-3c-C-D, beside variant 15, or a small test card.
