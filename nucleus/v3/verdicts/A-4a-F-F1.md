Card: A-4a-F-F1
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5 (medium)
Gate-session: T3 task nv3-A-4a-F-F1-gate-1 (a delegated review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3); independent P gate, risk tier R; it wrote neither the card nor any commit of the branch
Date: 2026-12-19
Gate-exit: GATE EXIT=0
Commit: 9f9624b67df6089c5fe74f6f565fceab04c6502a
Mutants: each on its own fresh `git archive 9f9624b67df6089c5fe74f6f565fceab04c6502a nucleus/v3 nucleus/v2 | tar -x -m` extract, exact count-asserted replacement, a copied pristine target with nucleus-store cleaned, only `-p nucleus-store --test btree_floor`, each run under `timeout 150`, every 60 s and 90 s row alone on the host, every extract deleted | 1 PASS-OVER-BACK -> t_alloc_restart_pool_floor 10/10 at 60.1 s, `the rounds: the test's deadline of 60 s passed ...` | 1c CONTROL FORCED-ORDER -> passes 10/10 at 2.2 s | 2 STRAY-PAUSE -> 10/10 at once | 3 DEADLINE-ZERO -> 10/10 at once, no SIGABRT | 4 JOIN-HANG -> 10/10 at 90.1 s, SIGABRT | 5 RESTART-KEEPS-EMPTY-MAPLEAF -> 10/10 at once, the tracker's 6 MapLeaf pins | suggested BYPASS-DOOR -> 10/10 at 90.1 s, SIGABRT | suggested PASS-OVER-BACK-UNFORCED -> passes 10/10 unforced, as the amended card says; forced, 10/10 at 60.1 s | ESCALATE 1's row, row 1's (a) alone -> 10/10 at 60.1 s | own WATCHDOG-LAST -> passes unforced 10/10; under row 1 it hangs (rc 124, 2/2) | own NOTE-DROPPED under row 1 -> 2/2 at 90.1 s, SIGABRT | own GUARD-REMOVED -> 2/2 at 90.1 s, SIGABRT | own NO-WANTED-GUARD -> 3/3 at once | own STRAY-ARM-REMOVED under row 2 -> 2/2 at 60.1 s | own FINISH-NO-NOTIFY -> passes, at 60.2 s (1/1): time only, outside the claim | own PANIC-IN-SCRIPT (a fault injection, not a mutant of the fix) -> hangs, rc 124, 2/2: the known limit ruled below
Followups: none

## Verdict in brief

**MERGE** on `9f9624b67df6089c5fe74f6f565fceab04c6502a`. The test can no longer hang on a passed-over pause. With the race forced, the Base's drop is a failure at 60 s that names `the rounds`; on the fixed build the same forced order passes 10 of 10. No defect. Four NITs. The worker's ESCALATE 1 was right and is ruled below: it is the card's text only.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, through the shallow `--no-local` clone. Printed scaffold id `8946e8c85817632156b98df0754896392c518d49` (after pass 234); sha256 `40a5b232...` and `8a784782...`; no `EXTRACT FAILED`.
- Run under the `CPUWeight=10000` scope, `CARGO_BUILD_JOBS=4`, alone on the host, 20:09:12 to 20:26:32 MST: **17 min 20 s**.
- `fresh-gate: commit 9f9624b67df6089c5fe74f6f565fceab04c6502a`; `fresh-gate: base 8946e8c85817632156b98df0754896392c518d49`; `fresh-gate: checks passed (5180 files hashed in 1.55 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 112 `test result:` lines, all ok: 1307 passed, 0 failed, 1 ignored. No known load row failed; nothing was re-run.
- Literal last line: `GATE EXIT=0`. Script exit 0. Stderr holds one line, `sh: 0: getcwd() failed: No such file or directory`; its source was not traced, and no step failed.

## Scope and correctness

- One file, `tests/btree_floor.rs`, +209/-31, four commits on `67f2bd95f30daaaab9b641cc1fda061570036cf7`. `git merge-tree --write-tree` of the tip onto the scaffold `8946e8c8` is clean (tree `cba1f96861b05e3922816bdf88a56803a02398d1`).
- **Limit 2:** every added line is in the card's Work 1-5 or quoted by its prose. The 31 removed lines are the Old blocks' rewritten lines, the three `ctl.next_event()` takes, the loop's `Arrived` arm and the old `let mut waiting`. No assertion, `want`, `stop`, predicate or constant changed, and no test was added, removed, ignored or weakened.
- **Limits 3 and 5:** one `wait_timeout`, one `Instant::now`, one `std::process::abort`, no `sleep`; no new `unwrap`, `expect`, `panic!`, `allow` or `unsafe`.
- **The three rules, by reading every changed function.** Every arrival reaches `take_arrival`, through the five waits' `others` or the loop's arm, except one that a wait's own `want` takes or that its `stop` makes an error. All three takes go through `next_event`. The watchdog starts before the script and is joined after it; `until` re-tests `done` on every wake.
- **S-STORE §15 "Timed waits"** binds store and C-T0 code; the watchdog is test code and meets its deadline by one timed wait. No spec sentence is in question.
- **Acceptance.** Lines 2-4 verbatim on a fresh extract, rc 0 (line 3: 30 of 30, 0.07-0.09 s a run). Line 5 read-only in the worktree: `scope: ok`. Line 1 was not run on its own: the gate's workspace test step covers it. Line 6 is the gate run. No line takes stdout and checks only `test result: ok`.

## Findings

DEFECT: none.

- NIT-1 (carrier: A-4a-F-F2, which edits this test): `FinishOnDrop` marks the deadline finished on a panic too, so a panic in the script with a thread paused still hangs, in the scope's join, with the watchdog gone. Shown by fault injection: rc 124, 2 of 2. Returning from `drop` when `std::thread::panicking()` is true bounds it (SIGABRT at 90.1 s, 1 of 1). The module doc's "a thread left paused fails that test instead of hanging the gate" is not true on that path.
- NIT-2: the abort's message says the controller "is past its waits, so a thread is blocked in the store". Under BYPASS-DOOR the controller is still in its wait, and after a panic a thread is paused, not blocked. It should say "most likely".
- NIT-3: `take_arrival`'s doc says "Nothing is dropped". That holds for arrivals; an insert's `Done` before the rounds is still dropped. An insert ends there only by failing, and the test then fails at 60 s, not at once.
- NIT-4: without `finish`'s `notify_all` a passing run takes 60 s and still passes; only the time would show it.

## Follow-ups

None.

## ESCALATE 1 (ruled)

- **(a) The worker was right to escalate, and right on the facts.** Row 1's (a) alone, unforced, fails 10 of 10 at 60.1 s, naming `the rounds`. `take_arrival` holds the file's only `waiting.push`, and the loop's own arm goes through it, so every arrival is dropped with no race needed.
- **(b) The amendment is the right correction; the card need say nothing more.** PASS-OVER-BACK-UNFORCED passes 10 of 10 unforced and fails 10 of 10 at 60.1 s when forced, as the amended sentence says.
- **(c) Not a REWORK cause.** The sentence described a suggested gate mutant. Nothing in the shipped test, `src/` or a spec depends on it.
- **(d) The pre-gate's questions 2-4.**
  - *The 60 s margin is enough.* A run takes under 0.1 s here, and the author measured at most 0.83 s at load 36. It passed inside this gate's workspace run. The deadline's text is right; the abort's is NIT-2.
  - *The panic path is a known limit, not a row.* It needs a second fault, a panic in a helper that by contract does not panic, and the Base hangs there too. NIT-1 gives the fix and its carrier.
  - *The watchdog's order is pinned well enough.* Spawned after `script.run(s)`, it survives the plain test and the hang returns under row 1. The comment at the spawn states the order, and row 1 catches a change to it. No row.

## Evidence

`~/.cache/nv3-review/gate-A-4a-F-F1/`: `01-extract.txt`, `02-fresh-gate.*`, `05-limit2.out`, `06-acceptance-*.txt`, `07-stage{2,3}.out`, `mut/<row>.{diff,build.log,runs.log,json}`, `tools/`.
