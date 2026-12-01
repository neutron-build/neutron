Card: A-4a-G
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 319ef3bd-3981-462c-8b65-8cfa8a077e81 (T3 Code review sub-agent, the independent P gate for A-4a-G, tier R; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; this agent wrote neither the card nor any commit of the branch, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 2cf83335e966a5756bb25d874fc3d624cba79e07
Mutants: each row on its own fresh `git archive 2cf83335 nucleus/v3 nucleus/v2 | tar -x -m` extract, applied by exact count-asserted replacement, with a copied pristine target (nucleus-store artifacts deleted), CARGO_BUILD_JOBS=4, at most 2 extracts at once, every extract deleted afterwards; OS-thread rows: the named test twice `--exact`, then the listed binaries whole once; harness rows: one census at the test's own bounds (1000 PCT executions, 400 000 steps) | 1 EVICT-AFTER-S1-FIXTURE -> t_root_latch_fair_cold 1000/1000, t_root_latch_fair_cold_loading 1000/1000 ("an EvictWrite followed S1's GateExclusiveWaiting: Pool { tag: 0, point: EvictWrite, key: Lpid(4), frame: FrameId(0) }"); 1 with the Base's predicate -> survives both, 0/1000 each (F1's vacuity, shown as the card asks); 2 WALK-LAST-SLOT-SKIPPED -> t_alloc_restart_race_loading 1000/1000 ("the image maps {1, 4, 5, 8, 9}, where every LPID allocated is {1, ..., 9}"); 3 MAPLEAF-WAIT-UNDER-INNER -> t_alloc_restart_race_loading 1000/1000 Deadlock; 4 SS07b′ -> frame_take_before_unpin ("(1, Exclusive, 1), not (1, Exclusive, 2)"); 5 SS07b -> frame_take_before_unpin (same text); 6 SS07 -> frame_take_before_unpin, ck_order map_take_under_latch; 6 SS06 -> frame_take_before_unpin, ck_order map_take_under_latch (and e6_after_map_built); 7 H-FRAME-EARLY -> frame_take_before_unpin ("(1, Exclusive, 1)"); 8 H-FRAME-LATE -> frame_take_before_unpin ("(1, Free, 2)"); 9 H-NONE -> frame_take_before_unpin; 10 CLAIM-UNDER-MAP-LATCH -> null_base_list_look, no hang ("the wait for Y's end took Seen(MapLatchParked, MapLeaf(3), FrameId(4294967295)), not Done(\"Y\")"); 11 SS17, H-NULL-EARLY, H-NULL-LATE, H-NONE (MapNullBase) -> null_base_list_look each; 12 MAPLEAF-FRAME-UNDER-INNER -> t_alloc_restart_race_written, _resident (and _mapinner, _level), each "a probe found the MapInner's latch held: [false]"; gate's suggested: READER-IO-UNDER-LATCH -> t_root_latch_fair_cold 1000/1000 (hook violation); READER-WAIT-UNDER-LATCH -> t_root_latch_fair_cold_loading 1000/1000 Deadlock; CREATE-WAIT-UNDER-MAPLEAF -> t_pin_load_race_l 1000/1000 Deadlock; MAPLEAF-CREATE-UNCONDITIONAL -> survives run (3), 0/1000 (expected, OQ-4, recorded not judged); OWN1 TAKE-BEFORE-LATCH (M4 (ii)'s take moved between `pin_resident` and `latch_exclusive`) -> UNCAUGHT by ck_map, ck_order, ck_reserve, ck_step2, ck_race, ck_unit (A-4a-G-F1); OWN2 WALK-INNER-LAST-SLOT-SKIPPED (the level-≥2 walk skips its last slot) -> t_alloc_restart_race_loading 1000/1000 ("the image maps {1, 2, 3}, ..."); correct build: frame_take_before_unpin and null_base_list_look 200 runs each, 400/400 passed
Followups: A-4a-G-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `2cf83335e966a5756bb25d874fc3d624cba79e07`.

- **All four follow-ups and both NITs are delivered.** Every one of the card's 12 mutant rows fails as stated, every harness row in every execution, and no row hangs a binary.
- **`src/` is exactly Work 1's two hunks.** The fire moves one statement up, under the frame's latch, and the variant's doc is replaced. No other `src/` line changes.
- **The trial merge onto the current scaffold e7a7767a is clean.** A-4a-F's eight files don't overlap this card's six. On the merged tree `ck_map` 31/31, `btree_race` 4/4 and `btree_harness` 4/4 pass.
- **One follow-up.** The gate's own mutant OWN1, a take made *before* the frame's latch is acquired, is caught by no test. This card's target (SS07b′) is the late side, which is now killed; the early side is a coverage gap a later card must close.

## 1. Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through the shallow `--no-local` clone (GATE-PROMPT step 1). The printed scaffold id was `e7a7767ab297b29167e55e5555cbedad4d442c51`, with no `EXTRACT FAILED`.
- It ran under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_BUILD_JOBS=4` and `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4a-G`, on the full id. stdout and stderr were captured to files.
- `fresh-gate:` lines:
  - `fresh-gate: commit 2cf83335e966a5756bb25d874fc3d624cba79e07`
  - `fresh-gate: base e7a7767ab297b29167e55e5555cbedad4d442c51`
  - `fresh-gate: checks passed (5178 files hashed in 1.49 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
- Steps: test, clippy, fmt, deny, wasm32, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`. enforcement-tests `SKIPPED (no scripts/ or tools/ change)`.
- Literal last line: `GATE EXIT=0`. One run; nothing stalled. **A-4a-F-F1** (`t_alloc_restart_pool_floor`'s 1-in-9 hang) did not occur, and it is not counted against this card: the card's commit predates A-4a-F's merge.

## 2. Scope and the trial merge

- `git diff f24cbe27...2cf83335 --stat`: `src/buf/pool.rs` (13), `src/buf/step2.rs` (2), and the tests `btree_harness.rs` (75), `btree_race.rs` (119), `btree_wb_support/mod.rs` (105) and `ck_map.rs` (223). That is exactly the card's Touch only list. No protected path.
- Acceptance lines 6, 7, 8 and 10 were re-run by the gate on the clean tip, and all print their success line. Lines 1–4 and 9 are covered by the gate run's test and wasm32 steps.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** Lines 2–4 grep an exact positive count (31, 4, 4), and line 5 checks an exact count of listed names (6). No line is weak.
- **Trial merge.** `card/v3-A-4a-G` merged with `--no-ff` onto `e7a7767a` with no conflict. The base-to-scaffold diff touches only A-4a-F's eight files (`btree/{alloc,mod,op}.rs`, `buf/lpids.rs`, `tests/{btree_floor,btree_restart,btree_spec,wb_unit}.rs`) and its verdict. On the merged tree (16d5677f, a gate-local commit, discarded) `ck_map`, `btree_race` and `btree_harness` pass 31, 4 and 4.

## 3. Correctness review

**Work 1 / 2.1: the hook under the latch.**
- `step2.rs` M4 (ii) now reads, in order: the copy, the comment, `list.take`, the fire, `drop(g)`, `drop(p)`. The diff is one line moved (Acceptance line 6).
- `fire_wb` is still a test of `wb.is_some()`. `fire` is empty without `test-hooks`. With `test-hooks`, it clones the hook under the slot mutex and releases that mutex before it calls the hook. So a build with no hook installed takes the same steps, and the hook never runs under the slot mutex.
- Against S-STORE 7.28: the take now visibly precedes the latch's release, as §13 step 2 requires. SF-B8's "holding nothing" rule (§15, "The interleaving harness") binds reports of waits and lock blocks, not pause points. Pausing under a latch is the existing practice: `MapNullBase` pauses under a map latch and `ClaimWritten` under a copy's latch. The firing thread holds the frame's latch and pin and no mutex, as the new doc says.
- No other test arms `MapFrameUnlatched`. `Ctl::marking_hook`, installed in the harness and race tests, only records the point and makes no pool call that could wait on the held frame latch.
- At the pause, `frame_info` takes the table mutex, `latch_info` reads the latch's state, and `image_map_info` takes the list's mutex. C holds none of these, so the controller waits on nothing C holds.
- One thread decides. C is released and joined before the record is judged, and `ReleaseAllOnDrop` stays first.
- SS07b′, SS07b, SS07 and SS06 each give `taken_to` 1 at the pause (rows 4–6). The placement rows give the card's texts (rows 7–9).

**Work 2.2: `null_base_list_look`'s join.**
- Y's end is now `pz.next_event()`, with `MapLatchParked` for MapLeafs 0..=8 reported before Y's release.
- Any event other than `Done("Y")` ends the wait. The controller then calls `release_all`, joins Y and C, and records `NullBaseLook::parked`. The test fails on `parked` after the `decided` check.
- On the correct build nothing else takes a map latch while C holds (1, 0)'s, so the added reports never fire: 200 runs, 200 passed. CLAIM-UNDER-MAP-LATCH fails in milliseconds with the card's text.

**Work 3: one shared image check.**
- `btree_wb_support::image_check`'s body equals the Base's `btree_race.rs:601–675` after the listed renames, up to rustfmt line joins. The gate diffed the two mechanically.
- S2 compares the image against the test's own walk through the file (`s2_tree_pages(file, ...)`). After the flip nothing is loaded through the pool.
- In `race()` the probe record is answered first. The image check's own error goes on `out.problems`, and the probe text reaches the failure (row 12).
- In `race_loading` the old `check`/`get` loop is replaced by the shared check, and its `problems` are returned as `Err`. That is equivalent for the old conditions, plus S2.
- Run (3) passes all 1000 executions, in the gate run and in the trial-merge run. WALK-LAST-SLOT-SKIPPED and the gate's OWN2 both fail it in 1000 of 1000, so the image check is live under the harness.

**Work 4: the cold variants' check.**
- The predicate is `matches!(msg, Msg::Pool { point: EvictWrite, .. })` over `log[s1_at..]`, with the firing named in the error.
- The removed "evict write" report was never awaited. `next_matching` passes `Reported` events without stopping, so removing it changes no wait, only the count toward `EVENT_BOUND`.
- Row 1's fixture fails both variants in every execution. The same fixture with the Base's predicate passes, which shows F1 was real.

**Rules.**
- No `unsafe`, no new `allow`, no `TODO`, and no non-test `unwrap`, `expect` or `panic`.
- No timing words in the four files (Acceptance line 8).
- The new public test items (`ImageOf`, its fields, `image_check`) are documented.
- Harness bodies return `Err`, and only the `#[test]` fns assert.

## 4. Findings

- **F1 (follow-up A-4a-G-F1, a test gap, not a defect of this card).**
  - The gate's mutant OWN1 moves `list.take(&self.poison, i)?;` from under the latch to between `pin_resident` and `latch_exclusive`.
  - It passes `ck_map` (31), `ck_order` (2), `ck_reserve`, `ck_step2`, `ck_race` and `ck_unit`.
  - It breaks §13 step 2 ("It takes a MapLeaf's content from its frame under the frame's latch"). A writer that latches the frame between C's pin and C's latch finds the MapLeaf taken, so it copies nothing. Its first mutation then moves the content to epoch `k+1`. C, latching after, sees `ce > k` and takes the `seen_newer` path. The epoch-`k` content, dirty and never copied, is lost to image `k`.
  - `frame_take_before_unpin` reads `taken_to` where the take must already be made, so it kills only a take that is late or missing. Its failure text ("the take was not made under the frame's latch") claims slightly more than it checks.
- NIT-1: when the probe record fails, `race()` now returns before `out.problems` (the scenario's own recorded problems) is reported. The card's text asks for exactly that order, so it is not a defect.
- NIT-2: Limit 5, runtime. Under host load 20–35 the trial-merge run took 297 s for `btree_harness`'s four tests in parallel, and the worker reported one 167 s run of `t_alloc_restart_race_loading` at load 13. Step counts, not wall time, are the load-independent measure, and all 1000 executions of every harness test pass within 400 000 steps. Reported; no count may be lowered.

## Follow-ups

- **A-4a-G-F1: the take before the frame's latch (OWN1).** A test that kills a M4 (ii) take made after the frame is pinned and before its exclusive latch is held.
  - Suggested form, on OS threads like `frame_take_before_unpin`'s fixture: W holds MapLeaf 1's frame latch exclusively (for example, paused inside a first touch, under that latch). C's M4 (ii) pins the frame and queues on the latch. `LatchQueued` for `MapLeaf(1)` is reported, and the controller reads `image_map_info().taken_to` there: 1 on the correct build, 2 under OWN1.
  - The other route: after W's release, judge the consequence, a copy of MapLeaf 1 in the reserve and image 1 holding its epoch-1 content.
  - OWN1, as this verdict defines it, must fail the new test in every run. SS06, SS07, SS07b and SS07b′ must keep failing `frame_take_before_unpin`.
