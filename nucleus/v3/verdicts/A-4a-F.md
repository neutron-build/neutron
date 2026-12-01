Card: A-4a-F
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 5806895d-99cd-40e8-a719-a885bc6423e0 (T3 Code review sub-agent, the independent P gate for A-4a-F, tier R, effort high by the owner's brief; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, its pre-check, its ruling, nor the implementation, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: f68a5a7daa0703ab2650439f30a4ef1fb5836246
Mutants: each on its own fresh `git archive f68a5a7d nucleus/v3 nucleus/v2` extract, only the named binaries, CARGO_BUILD_JOBS=4, two at a time, each row run once, extract deleted after: 1 FRESH-ONE-LEAF -> alloc_straddle_restarts_once ("restart budget 4 exceeded: this is Restart number 5") + lpid_fresh_run (a) (`Restart { leaf: 4, leaves: [4], emptied: [4] }` for `Taken { [7, 8] }`); 2 FRESH-SKIPS -> lpid_fresh_run (b) (`Taken { lpids: [8, 9] }`); 3 L2-REPLAN-OFF -> lpid_fresh_run (b) (`leaves: [3]`); 4 RESTART-PINS-FIRST-ONLY -> alloc_restarts_once_for_k_mapleafs (`[NeedMapLeaf(4), (5), (6)]`) + alloc_straddle_restarts_once (`[NeedMapLeaf(2), NeedMapLeaf(3)]`) + t_split_reserve_order (`[NeedMapLeaf(4), EmptiedMapLeaf(4)]`); 5 RESTART-PINS-COLD-ONLY -> lpid_fresh_run (e) (`leaves: [4]`) + t_split_reserve_order (`[NeedMapLeaf(4), EmptiedMapLeaf(4)]`); 6 G28 A2-KEEPS-ALL-HELD -> alloc_drops_held_pins_it_took_nothing_under (`Some(Ok(([5, 6], 1)))`); 7a ALLOC-RETRY-LOWEST -> t_alloc_restart_progress (2 for 1); 7b RESTART-KEEPS-EMPTY-MAPLEAF -> restart_drops_emptied_mapleaf (4 for 3) + restart_drops_emptied_pin_before_pinning_another (`[Ok((4, 3))]`); 8 BASE (the pre-check's compiling form) -> alloc_straddle_restarts_once (budget panic) + alloc_restarts_once_for_k_mapleafs (three restarts) + lpid_fresh_run (a) | own: G1 RESTART-KEEPS-EMPTY-MAPLEAF against the re-cut t_alloc_restart_pool_floor -> CAUGHT 7 of 7 runs by the tracker ("a thread holds 6 MapLeaf pins and 0 tree-page pins, past 5 and 10"); G2 RUN-FROM-NEXT-PLUS-1 (`plan`'s run starts at `next + 1`) -> lpid_fresh_run (b) (`Taken { lpids: [8, 9] }`); lpid_table passes under it (NIT-1)
Followups: A-4a-F-F1, A-4a-F-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `f68a5a7daa0703ab2650439f30a4ef1fb5836246` (base `39d5f8ce`; scaffold at the gate run `f24cbe27`, which adds C-2h and touches only nucleus-sql).

- **Gate run:** the scaffold's `fresh-gate.sh` ran under the `CPUWeight=10000` scope. It printed `fresh-gate: commit f68a5a7d…`, `base f24cbe27…` and `checks passed (5174 files hashed in 1.57 s)`. Every step is `EXIT=0`: test, clippy, fmt, deny, wasm32, core-paths-selftest, api-surface-selftest and api-surface. All 112 `test result:` lines are ok (1302 passed), and stderr is empty. The last line is `GATE EXIT=0`.
- **Trial merge** onto `f24cbe27` is clean (`git merge-tree --write-tree`).
- **Scope:** 8 files, all in Touch only. The diff of `alloc.rs` and `mod.rs` is doc lines only (Acceptance line 5's filter gives 0 lines). No `unsafe`, `allow`, `unwrap`, `expect` or `panic!` is added in `src/`, and the three test files have no timing words.
- **Host smoke:** the card has no Host smoke section.
- **Interim Acceptance rule:** met. Line 3 is the only line that takes cargo's stdout, and it checks the six named tests with `= 6`.
- **A-4a-E-B-F2 is delivered.** So is A-4a-C-F1.
- **Work 4.6:** the R_MAP bound is still asserted at each round's end, at the Base's check site. It is not weakened to an end-only check. The peak is **21 of R_MAP 30**. The re-cut thins the scenario, and one pre-existing harness race (F1) can hang the test.

## 1. The livelock is gone (focus 1)

| Check | Base (`effb15a5`: the Base engine, with the card's tests) | Tip `f68a5a7d` |
|---|---|---|
| `alloc_straddle_restarts_once` | FAILED: "restart budget 4 exceeded: this is Restart number 5" | ok |
| `alloc_restarts_once_for_k_mapleafs` | FAILED: `[NeedMapLeaf(4), (5), (6)]`, three restarts | ok: one restart |
| `zz_esc1.rs` (A-4a-E-B's reproduction, scratch) | `40 restarts: ["NeedMapLeaf(2)", "NeedMapLeaf(3)", "EmptiedMapLeaf(3)", ×…]; allocated []` | `insert Ok(true); 1 restarts: ["NeedMapLeaf(2)"]; allocated ["[11, 12]"]` |

The engine matches 7.28 §5.6 when read block by block:
- **The run.** `run_end` advances across `held_sorted` from `next`, with checked arithmetic. Per MapLeaf, the run is `max(base, next)..min(end, run_end)`, so it is unbroken and lies only under held MapLeafs.
- **`emptied`.** It is S-RHO's "neither a free LPID below `next_lpid` nor an LPID of that run".
- **L2's replan.** It `retain`s `held_sorted` less `emptied`, then runs L3's fill.
- **Both `Restart` answers.** Each carries `need` whole, moved out with `mem::take`, resident MapLeafs included.
- **The `Cause::Alloc` arm.** It drops `emptied`, then pins `r.leaves` in order, pushing each pin to `self.held` before the next A4 call, so `fail_stop` sees them.
- **Limit 2** holds. Nothing allocates under the free-set lock except the unreachable `Internal` message, which is built the same way the existing `raise` paths build theirs.

## 2. Work 4.6, `t_alloc_restart_pool_floor` (focus 2)

**The assertion was kept.** `btree_floor.rs:1272–1281` (tip) computes `dirty_pin_holders` at each round's end. If the result is `> report.r_map`, it pushes a problem, and that fails the test. This is the Base's check, at the Base's site.

The figure from the last commit, "once both inserts ended", goes only into the `println!` (`:1066`). It is an extra report, not a replacement for the check, and it is not the peak: it was 0 in all 8 completed pristine runs. Ruling: the bound is asserted at the peak the test makes (a round's end, where Z's splits have dirtied the most). It was not moved to the end, and it was not weakened.

**Peak against R_MAP.** These are 8 completed runs of the pristine tip, forced rebuild, under load average about 14:

| Measure | Values |
|---|---|
| Peak §4.1 MapLeafs at a round's end | 6, 7, 8, 7, 14, 9, 21, 8 |
| Highest peak | **21 of R_MAP 30** |
| Z's splits per run | 0, 0, 4, 0, 8, 5, 8, 4 |
| Tracker | I1 and I2 4 MapLeaf / 7 tree pins, within its limits 5 / 10; Z ≤ 1 / 3; as on the Base |
| Worker's reported peak | 8 |

The Base engine on the Base test peaked at 9–22 (pre-check).

**What the re-cut changed.**
- `ALLOCATION_ROUNDS = 1` replaces "each of an insert's first `h + 2` restarts". That is the ruling's "one insert's allocation", read literally.
- Each round now serves all the MapLeafs its one restart pinned.
- Every other assertion is unchanged.

**Why this is not REWORK.**
- The Base's rounds also already served every MapLeaf held at the arrival. What actually changed is the round count, 5 per insert down to 1.
- With 5 rounds on 7.28, the pre-check measured 32–37 > 30. With 1, the top of the range (21) matches the Base's (22).

**What it costs (F2).**
- In 3 of 8 runs Z took no LPID, and in 3 of 8 one insert was served no round. Those runs check R_MAP against nearly no adversary.
- Whether R_MAP must also hold under the multi-round adversary is a sizing question that the ruling routed around. It was not answered.

**A hang (F1).**
- In 1 of 9 pristine runs (`Pf8`), the test hung: 900 s, then 15 min more, at 0 % CPU.
- Four threads were left:
  - the controller, in `Ctl::next_event`, at the rounds loop (`btree_floor.rs:1262`);
  - one insert, paused at a tree-hook point in L7;
  - Z, idle in `Rounds::take`;
  - the harness main thread.
- These stacks come from a heuristic scan of `/proc/<pid>/mem`, because no gdb is installed; they are saved in scratch.
- Most likely cause, by reading: before the rounds loop, `next_matching(FLIP_DONE)` and `wait_both(BLOCKED)` pass over any other event. That includes a `pause_each(BEFORE_ALLOC)` arrival from an insert that won the gate between the flip's `drop` and its `FLIP_DONE` note. Nothing then releases that insert.
- That code is A-4a-E-B's and unchanged by this diff (`git diff` touches only the rounds loop, `Rounds` and `z_worker`), and the card forbade other edits to the file. So this is a pre-existing test defect, not a cause for REWORK here. It can still stall a gate run.

## 3. No regression (focus 3)

- **§4.2 lowest-first.**
  - L1's candidates are ascending. A held MapLeaf past `next_lpid`'s has no bitmap candidate below `next`, so the run comes after every free LPID below it, and L1 takes its lowest `n`.
  - Within the run, the lowest LPIDs are taken first. `FRESH-SKIPS` and `G2` both break this, and `lpid_fresh_run (b)` kills both.
  - L3 orders the fill: candidates, then the lowest free LPIDs outside `held`, then fresh LPIDs from `run_end`.
- **§5.4's `n` limit, by reading.**
  - An L2 or L3 restart arises only when the candidates number fewer than `n`. Then every kept held MapLeaf has at least one candidate in the plan, and every MapLeaf in `leaves` has at least one plan LPID; these are disjoint.
  - So the held MapLeafs plus `leaves` number at most `n` after any `Cause::Alloc` restart.
  - An emptied MapLeaf that reappears in `leaves` is dropped and pinned once, which the code comments say.
  - The floor tracker never exceeded 4 MapLeaf pins of its limit 5.
- **A-4a-E-B's tests.** The full suite passes in the gate run, with no failure line, including `btree_harness` (its `t_alloc_restart_race_loading` ran past 60 s, normal under load), `btree_race` and `btree_floor`.

## Findings

- **F1 (pre-existing, A-4a-E-B harness):** `t_alloc_restart_pool_floor` can hang. A pause arrival that is passed over before the rounds loop is never released. Seen 1 time in 9.
- **F2 (coverage and spec question):** the re-cut test is vacuous in some runs. The open question is whether R_MAP must hold across several emptying rounds of one allocation.
- **NIT-1:** `lpid_table`'s exhaustive table never reaches "`next_lpid` is the last LPID of an unheld MapLeaf and the next MapLeaf is held". FRESH-SKIPS (as the pre-check saw) and my G2 both pass it, and only `lpid_fresh_run (b)` kills them.
- **NIT-2:** f68a5a7d's subject, "reports the MapLeafs §4.1's pins hold once both inserts ended", can be read as moving the bound to the end. It is only an extra report, and the assertion stayed at each round's end.
- **NIT-3:** the `ALLOCATION_ROUNDS` doc says the Base's rounds "each pinned one MapLeaf". Its rounds already served every MapLeaf held at the arrival. The change is in the count of rounds, not in how a round is keyed.
- **Gate method note:** two pristine re-runs ran after a mutant in the same target dir. Archive mtimes made cargo keep the mutant binary, so those runs were discarded and re-run with a forced rebuild. Every mutant row rewrote a source file, so each rebuilt from its own extract (each log shows `Compiling nucleus-store`).

## Follow-ups

**A-4a-F-F1 — `t_alloc_restart_pool_floor` hangs on a passed-over pause (test, A-4a-E-B's harness).**
- `PoolFloor::run`'s pre-loop script waits with `next_matching(…FLIP_DONE…)` and `wait_both(…BLOCKED…)`, and both drop every other event.
- An insert that takes the gate between the flip's `drop(flip)` and `note(FLIP_DONE)` can reach `BeforeAlloc { lpids: 4 }`, whose `pause_each` arrival is then dropped. The insert stays paused, and the rounds loop blocks in `next_event` forever.
- Observed once in 9 pristine runs at load about 14. The stacks are in the gate's scratch (`hang-stacks.txt`).
- The fix:
  - Seed the loop's `waiting` from every `BEFORE_ALLOC` arrival seen before it, or release such arrivals where they are passed over.
  - Make any passed-over `Arrived` a test failure, not a silent drop.
- Rank: before any gate relies on `btree_floor` again, since a hang stalls `gate.sh`.

**A-4a-F-F2 — the pool-floor test's single round: coverage and the R_MAP question (test, plus a spec question).**
- Under the re-cut (one round per insert's allocation), Z took no LPID in 3 of 8 runs, and one insert was served no round in 3 of 8. Those runs bound R_MAP against almost no adversary. The peak over 8 runs was 21 of 30.
- The test should assert that at least one round took an LPID and that each insert was served, or the fixture should make that deterministic, so that a vacuous run fails instead of passing.
- Separately, the spec owner should rule on the pre-check's measurement: with A-4a-E-B's original `h + 2` rounds per insert on 7.28, §4.1's pins reached 32–37 > R_MAP 30.
  - Either that adversary (an allocation emptied repeatedly within one epoch, with the flip stand-in forbidding write-back) is outside what R_MAP sizes, and the test should say so,
  - or it is a 7.28 sizing gap.
- The ruling avoided the question by cutting the round count; it did not answer it.
