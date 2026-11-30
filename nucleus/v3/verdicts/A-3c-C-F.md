Card: A-3c-C-F
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session cf9fe6bc-eef2-4c5a-9634-786376821105 (T3 Code review sub-agent, the independent P gate for A-3c-C-F, tier R; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; this agent wrote neither the card nor any commit of the branch, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 0e655c30c348831adfa7b69d2589e22687cfc583
Mutants: each on its own fresh `git archive | tar -x -m` extract of the commit (nucleus/v2 beside nucleus/v3), A-3c-C-D's gate tools unchanged (impl_mutants.py sha256 97e99bec...), a copied pristine target with nucleus-store's and nucleus-env's artifacts deleted, each named test twice with --exact, the whole ck_step2 binary once (28 threads, 150 s limit, used only to detect a hang) | F1's six faults, each now FAILS rather than hangs: 1 STEP2-NO-WAIT -> t_step2_waits_for_claimed_copy 2/2, t_step2_drain_reserve 2/2 and 20/20 (was HANG); 2 IMAGE-RECORD-AFTER-RELEASE -> t_step2_waits_for_claimed_copy 2/2, t_step2_drain_reserve 2/2 and 20/20 (was HANG); 22 SLOT-NO-RECHECK -> t_step2_take 2/2, t_step2_record_order 2/2 and 20/20 (was HANG); 28 D1-TRY-LATCH -> t_step2_d1_wait 2/2, t_step2_phase_order 2/2 and 20/20 (was HANG); OWN-C MAP-TAKE-UNMARKED -> t_step2_take 2/2 and 20/20 (was HANG); OWN-D EXHAUST-BLOCKING-CLAIM -> t_step2_starts_again 2/2 and 20/20 (was HANG) | census, no HANG in any row and every named kill at A-3c-C-D's message: rows 3-21, 23-27, 29-34, 18b, 28b, P -> as verdict A-3c-C-D §7, 2/2 each; 4g -> t_step2_map_copy 2/2; 14b -> t_step2_two_checkpoint 2/2; Pg -> t_step2_victim 2/2; H-AFTER, H-BEFORE, H-NONE -> t_step2_claim_overlap 2/2; OWN-B -> t_step2_claim, t_step2_record_null, t_step2_record_order 2/2; F3-SS04 -> t_step2_stale_detach 2/2; F3-SS06, SS07, SS11, SS17, SE01, SG02 -> no test fails, no HANG (as A-3c-C-D §9) | gate's own (test-side): G1 W of t_step2_stale_detach panics with C paused at MapDetached -> t_step2_stale_detach 2/2 (fails, no hang); G3 W1 of t_step2_starts_again panics after its release, frames held -> t_step2_starts_again 2/2 (fails, no hang); controls G2 (G1 without the guard), G4 (G3 without Work 4's move of `held`), G5 (OWN-C without t_step2_take's guard) -> each HANGS, as expected | pristine: whole binary 1500/1500 (3 x 500 at once); drain_reserve, record, record_order, phase_order, starts_again, take 300/300 each with --exact
Followups: none

## Verdict in brief

**MERGE** on `0e655c30c348831adfa7b69d2589e22687cfc583`.

- **The fresh gate passes.** Scaffold `f8ae9660`, `GATE EXIT=0`, stderr empty, 105 `test result:` lines all `ok` (1267 tests; `ck_step2` 28 passed in both of its runs).
- **F1 is delivered.** Each of the six faults of A-3c-C-D-F1 now fails its named test on two runs and on 20 more, and ends the whole binary; none hangs.
- **The census is clean.** 53 rows: every other form the A-3c-C-D gate ran, plus that gate's seven A-3c-C-C-F3 orders. No row hangs any test of the whole binary. Each named kill fails at the same message as in the A-3c-C-D gate's logs. The whole-binary failure counts equal §7's, plus exactly the formerly hung test, which now fails.
- **No correctness regression.** All 28 tests pass, and no assertion is removed or weakened (the 6a8df3d1 diff removes only comments and the narrower form of two wait arms; 214 error checks before and after). The new wait-set events cannot end a correct build's wait early, and the guard cannot release a correct wait early (§4). Only `tests/ck_step2.rs` changed.
- **The guard and the move of `held` are load-bearing.** Controls G2, G4 and G5 hang without them.

## 1. The gate run

- **The extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id is `f8ae96608244f1147778f5edb6435e1d107247b5`. Neither file failed to extract, and `$fg` was removed afterwards.
- **The command.** It ran from `~/Workspace/neutron-v3` on the full tip id, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-F`. The scope worked. The mutant builds ran beside it.
- **The output.** Below is stdout without the test and self-test lines. stderr was empty. No known load or zombie row failed, so no step was re-run.

```
fresh-gate: commit 0e655c30c348831adfa7b69d2589e22687cfc583
fresh-gate: base f8ae96608244f1147778f5edb6435e1d107247b5
fresh-gate: checks passed (5158 files hashed in 3.20 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
advisories ok, bans ok, licenses ok, sources ok
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
api-surface: self-test: 235 case(s), 0 failed
STEP api-surface-selftest EXIT=0
api-surface: 29 file(s) clean
STEP api-surface EXIT=0
GATE EXIT=0
```

## 2. Scope, base and the trial merge

- **The diff.** `git diff nucleus/v3-scaffold...0e655c30` changes one file, `nucleus/v3/crates/nucleus-store/tests/ck_step2.rs` (+110 −17). That file is in Touch only. Nothing changed under `src/`, `tests/buf_support/` or `tests/wb_support/`.
- **The base.** The merge base is `6a8df3d1`. The scaffold has since moved to `f8ae9660`, which adds C-2e in nucleus-sql only. A trial `merge --no-commit` of the tip onto `f8ae9660` was clean and touched only `ck_step2.rs`.
- **Acceptance lines 3 and 4**, run on a fresh `--no-local` clone of the branch: both print their `ok:` line and exit 0. Lines 1 and 2 are inside the gate's test step. Line 2 greps the exact `28 passed`, and no line takes `cargo test`'s stdout weakly, so there is no Interim Acceptance defect.
- **Host smoke.** The card has no `## Host smoke` section. No code calls `systemd-run` or a bus socket.

## 3. The six faults of F1

Each row ran on its own fresh extract. Each row's F1 test was run as a named test: twice with `--exact`, then 20 more times.

| Row | Original kill (unchanged message) | F1 test: was → now | Where it fails now | Whole binary: A-3c-C-D → now |
|---|---|---|---|---|
| 1 STEP2-NO-WAIT | waits_for_claimed_copy 2/2 | drain_reserve HANG → 2/2, 20/20 | (a): "C never queued on frame N before it ended" (the wait ended on `LatchQueued`/MapLeaf 2) | 1 fail + 1 hang → 2 fail |
| 2 IMAGE-RECORD-AFTER-RELEASE | waits_for_claimed_copy 2/2 | drain_reserve HANG → 2/2, 20/20 | the same check | 5 + 1 hang → 6 fail |
| 22 SLOT-NO-RECHECK | take 2/2 (`Corrupt`) | record_order HANG → 2/2, 20/20 | `first_after` = `Seen(LatchQueued, MapLeaf(3), _)` | 2 + 1 hang → 3 fail |
| 28 D1-TRY-LATCH | d1_wait 2/2 | phase_order HANG → 2/2, 20/20 | "no Step2CopyWrite of page 5's copy came before C's end" | 2 + 1 hang → 3 fail |
| OWN-C | — | take HANG → 2/2, 20/20 | the raw `Invalid(..)` of a `?` taken while C is paused, returned through the guard | 0 + 1 hang → 1 fail |
| OWN-D | — | starts_again HANG → 2/2, 20/20 | `deciding` = `Seen(LatchQueued, Lpid(0), N)` after one candidate | 0 + 1 hang → 1 fail |

Row 28b (D1-TRY-LATCH form (b) alone) also hung `t_step2_phase_order` in the A-3c-C-D gate's whole-binary run (§7 records it 2/2 on `t_step2_d1_wait` and names no hang). It now fails there too.

## 4. Correctness of the controller changes (Limit 2, Limit 3)

- **Limit 3 (iii): the guard.** `ReleaseAllOnDrop` is defined once and documented with F1. It is the first local in all 20 `thread::scope` closures in the file, one per controller (the two other `thread::scope` matches are doc comments). `Pauser::release_all` only sets existing pauses to `Released` and wakes waiters. It sends no event and does not stop a later `pause_at` from re-arming. Each controller has one scope, and no pause armed before a scope is meant for code after it.
  - So on the normal path the guard can only free a thread that would otherwise hang the scope's join, and a correct build has none.
  - It cannot end a correct wait early: it runs only when the closure returns, after every wait in that closure.
- **Work 4, `t_step2_starts_again`'s `held`.** The four frames move into the closure right after the guard. Locals declared later drop first, so a `joined(w1.join())?` return releases them before the scope joins C (whose D2 latches every reserve frame blocking) and W3. The outer `held` is used nowhere else; `StartsAgain.held` is the `info` value. Dropping a `ReserveFrame` equals `release_unused` (which only drops its fields). G3 and its control G4 show that the move is what ends that path.
- **Work 1, `drain_lpid_case`.** The added `LatchQueued`/MapLeaf 2 event can only release W sooner. On a correct build, C reaches MapLeaf 2 only in the map phase, and the map phase follows D2's wait on frame N, which W holds. So the first queueing is frame N's, as before. The post-scope checks (`queued` present, `started` after it, no drain wait) read the same `events` list. An extra event after them changes no position they test.
- **Work 2, `record_case`.** Both reports are made before C's spawn.
  - Before the controller releases C from `MapSourceFrame`, neither event can occur on a correct build. C is paused at M's source frame, before any `MapBuilt` of M. Y does not queue on its own MapLeaf 3. If either event did occur, `second`'s `arrived` check would fail rather than pass silently.
  - After the release, a correct C stops at the re-check pause or on Y's copy latch before it can build M or walk to MapLeaf 3.
  - The later waits (`then`, `release_c_unless_ended`) pass over `Seen`.
- **Work 3, `t_step2_phase_order`.** The second loop is skipped only when `deciding` is `Done("C")` or `Disconnected`. On a correct build `deciding` is C's `LatchQueued` on page 5. The loop body is unchanged.
- **Work 5, `t_step2_starts_again`.** The `LatchQueued`/`NO_KEY` report moves before W3's spawn, and the deciding wait also ends on it.
  - While the deciding wait runs, W1 is paused and C is not yet spawned, so only W3 can queue on a reserve frame, and §5.6 says it never blocks.
  - The `queued` loop after it reads the same reports as before.
- **Assertions.** Every line the diff removes is either a comment or the narrower form of a widened wait arm (`queued`, record's `LatchQueued` arm), or it is re-added re-indented (phase_order's loop). There are 28 `#[test]`s and 214 `Err(format!`/`return Err` checks, before and after. No fixture, pause point or marker changed.
- **Limit 3 (iv).** No clock: Acceptance line 3, and no `sleep`, `Duration`, `Instant` or `yield_now` in the file. No `unsafe`.
- **Work 0's site list** (the worker's RESULT item 1) matches the gate's reading. Its added sites, `record_case` 3376 and `t_step2_starts_again` 4895 (frames held, no pause in force), are covered by the guard and by Work 4. `d1_wait_reader_case` has no `?` between R's hold and `go_tx.send`.
- **Runtime.** The pristine whole binary takes 0.18 s at 28 threads, so each test is far inside Limit 4's 30 s.

## 5. Census

All 53 rows exited cleanly: the six above, rows 3–21, 23–27, 29–34, 18b, 28b, P, 4g, 14b, Pg, H-AFTER, H-BEFORE, H-NONE, OWN-B, and F3-SS04/SS06/SS07/SS11/SS17/SE01/SG02.

- **No hangs.** No whole-binary run timed out.
- **Kills unchanged.** For every row, the named tests' first-run panic message matches the A-3c-C-D gate's log of the same row (CRC values masked). For all rows but the six and 28b, the whole-binary failure count equals that gate's.
- **The F3 orders** behave as §9 of verdict A-3c-C-D records: SS04 is caught by `t_step2_stale_detach`, and the other six fail no test.

## 6. Follow-up status

- **A-3c-C-D-F1: delivered.** It closes when this card merges. Items (a)–(e) are each done as the card pins them, and its acceptance holds: rows 1–34, OWN-C and OWN-D hang no test, and every named kill is unchanged.
- **Outside this card (no new card).** The card's Notes name one hang it cannot see: a blocking request that reports nothing. A-3c-C-E's harness form (ii) covers it.

## 7. NITs

- **NIT-1: Work 3 skips the second loop on `deciding == Done("C")`.** A `Step2CopyWrite` that came before C's end inside the deciding loop is not counted. So under a fault that writes the copy and then ends C without queueing, the failure message would name D2-BEFORE-D1 for a different cause. The test still fails rather than hangs, and under row 28 the message is accurate.
