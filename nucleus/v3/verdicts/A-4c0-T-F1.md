Card: A-4c0-T-F1
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: S (OWNER DECISION 2026-12-01: tests only, no src/ file in Touch)
Gate-model: zai-coding-plan/glm-5.4
Gate-session: a fresh GLM 5.4 max session (T3 Code review sub-agent, clientRequestId nv3-A-4c0-T-F1-gate-1; this agent wrote neither the card nor any commit of the branch, and is not the orchestrator)
Date: 2026-12-01
Gate-exit: GATE EXIT=0
Commit: c739f1d77e739f6fd110660b3f7fda41dd9ae94e
Mutants: each row on its own fresh `git archive c739f1d77e739f6fd110660b3f7fda41dd9ae94e nucleus/v3 nucleus/v2 | tar -x -m` extract with a copied pristine target (nucleus-store's and timed_wait's artifacts deleted), applied by exact count-asserted replacement on the extract only, narrow (`-p nucleus-store --test timed_wait`), CARGO_BUILD_JOBS=4, at most 2 extracts at once, every extract deleted afterwards; harness rows: the named test 3 times `--exact`, the binary whole once, one census at the test's own bounds per preset with `kill_evidence` and each first failure replayed again by hand | 1 OWN-3 T6-IN-T5 -> t_timed_wait_harness_lock_order 3 of 3, `Deadlock` at PCT execution 11 with the card's schedule (PCT 131/1000, first 11; RANDOM 348/1000, first 0; replayed; share met) | 1c CONTROL -> passes 3 of 3, binary 17 passed, 0 of 1000 failing under both presets and at a second seed | suggested T6-ZERO-INVERTED, the author's form (the real inversion at the zero wait, clock.rs:339-341) -> passes the test 3 of 3 and the binary whole, 17 passed: UNCAUGHT, outside the test's claim as the card says (A-4c0-T-F2); the card's sentence read literally (the two drops swapped) -> passes, equivalent | own: OWN-A T5-NODROP -> t_timed_wait_harness_lock_order 3 of 3, `Deadlock` at 11 (131/348, second seed 136/329) | own: OWN-B STEP-LATEST -> t_timed_wait_harness_lock_order 3 of 3, `Deadlock` in `await_waiting` (489/1000 PCT, 144/1000 RANDOM; also `_steps`) | own: OWN-C DEADLINE-LEFT -> t_timed_wait_harness_lock_order 3 of 3, `Violation` "B ended TimedOut with the clock at 4ms before and 10ms after" (445/1000 PCT, 739/1000 RANDOM; also `_rewait`) | own: OWN-D T5-TRYLOCK -> t_timed_wait_harness_lock_order 3 of 3, `Violation` "the waiter's timed wait answered Poisoned" (119/1000 PCT, 323/1000 RANDOM; five other tests too)
Followups: A-4c0-T-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `c739f1d77e739f6fd110660b3f7fda41dd9ae94e`, by the owner's decision of 2026-12-01 (a tests-only card with no `src/` file in Touch takes a GLM gate), at tier R depth.
- The one named mutant, OWN-3 (T6 inverted inside T5), fails `t_timed_wait_harness_lock_order` 3 runs of 3, by `Class::Deadlock` at PCT execution 11 with the card's schedule; under it the binary reads `16 passed; 1 failed`, the new test alone.
- **Ruling on the sampled kill (S-STORE §15, draft 7.28): the card's evidence satisfies the spec.** The fixture's exhaustive search reaches the cap, which is what lets a test be sampled; the kill is shown with its first failing execution by seed and index, replayed, and its count (131 and 348 of 1000, over the 5 % share). The hook-steered form is required by that sentence of a kill *below* the share, which this one is not.
- The correct build passes 1000 of 1000 under each preset and at a second seed; Acceptance lines 2 to 5 pass verbatim; the scope is the card's Touch only and Work 1 is applied byte for byte.
- **No defect.** One follow-up, not this card's: the zero wait's own T6 order (`clock.rs:339-341`) has no test in the binary (A-4c0-T-F2).

## Gate run

GATE-PROMPT step 1. The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through the shallow `--no-local` clone, hooks off, content-checked against the scaffold tree's blob ids (`f4914679…` and `d620474d…`; no replace ref in the extract clone; no `EXTRACT FAILED`). The printed scaffold id was `67f2bd95f30daaaab9b641cc1fda061570036cf7`. The card's copy was never used and nothing ran in the worker's worktree. The extract was removed afterwards.

Run plainly (no `systemd-run`, which this gate may not use): `cd ~/Workspace/neutron-v3 && PATH=$HOME/.cargo/bin:$PATH CARGO_BUILD_JOBS=8 CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-A-4c0-T-F1 bash "$fg/fresh-gate.sh" c739f1d77e739f6fd110660b3f7fda41dd9ae94e`, started at once, on the full 40-hex id.

Verbatim (stdout; the 235 `ok   api-surface self-test:` lines are left out here; stderr was empty, 0 bytes):

```
fresh-gate: commit c739f1d77e739f6fd110660b3f7fda41dd9ae94e
fresh-gate: base 67f2bd95f30daaaab9b641cc1fda061570036cf7
fresh-gate: checks passed (5180 files hashed in 2.85 s)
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
api-surface: dependencies and targets of 1 standard-tier crate(s) checked
api-surface: 29 file(s) clean
STEP api-surface EXIT=0
GATE EXIT=0
```

- `GATE EXIT=0` is the literal last line; the script's exit was 0. Wall time **3,671 s (61 min 11 s)**, 22:27:31Z to 23:28:42Z, on a host whose load average ran from 4 to 98 while other gates and sessions worked beside it (the pre-gate's run of the same commit took 20 min on a quieter host). The load changed no result: every step is a count or a comparison, and the one binary with real-clock waits, `timed_wait`, passed whole in 17.37 s, under its 60 s.
- gate.sh's test step: 112 `test result:` lines, all `ok.`; **1308 passed, 0 failed**. The `timed_wait` binary's line: `test result: ok. 17 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 17.37s`.

**Known load and zombie rows (FAST-TRACK §3): none.** The enforcement step, where they live, was skipped (no `scripts/` or `tools/` change). The run was green the first time, so no re-run was due and none was made.

## Scope and acceptance

- `git diff nucleus/v3-scaffold...HEAD --stat`: `nucleus/v3/crates/nucleus-store/tests/timed_wait.rs | 88 +- (87 insertions, 1 deletion)`, one file, in the card's Touch only; nothing under `src/`, `tests/harness/` or any protected path. One commit on the Base, `67f2bd95`.
- **Limit 2, checked by applying the card.** The Base's file with Work 1.1's and 1.2's Old/New pairs and Work 1.3's rust block applied, each by exact count-asserted replacement where the card puts them, is the tip's file byte for byte (1381 lines). The sixteen tests are the Base's, in the Base's order; the binary goes from 16 to 17.
- Acceptance lines 2 to 5, verbatim from the card's text, in a scratch extract of the tip (lines 2 to 4) and in a fresh `--no-local` clone of the card branch with the scaffold fetched (line 5): all exit 0.
  - line 2: `test result: ok. 17 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 17.27s`;
  - line 3: `t_timed_wait_harness_lock_order: 20 of 20 runs passed, each under timeout 120` (0.92 s to 3.93 s a run on the loaded host; a run is 2,000 model-checker executions, a count and not a clock);
  - line 4: `ok: T6 inside T5 is judged by two timed waiters on one mutex under both presets, with no held wake and no platform clock; timing words: none`;
  - line 5: `scope: ok`.
- Line 1 (the whole crate) was not re-run on its own: the gate's test step is the full run of the workspace, the crate included. Line 6 is the fresh-gate run.
- No `unsafe`, no `allow`, no `unwrap`/`expect` outside the `#[test]` function's own two `unwrap()` calls, no new pub item, no TODO (PLAN §6.1). The Interim Acceptance rule: line 2 greps the exact `17 passed`, line 3 the exact `1 passed`; no weak line.

## Review (tier R: every changed function)

`lock_order` and `t_timed_wait_harness_lock_order`, line by line, against the harness at the Base (`clock.rs` 306-379, `mod.rs` 261-283, 481-520):
- `s1` is `Some(4 ms)` on every schedule of a correct build: `A` is parked before `B` is spawned, and `B`'s deadline is 10 ms or 14 ms.
- The test admits exactly the correct build's three outcomes for `B`: `(0, 10 ms)`, `(0, 14 ms)` (the step between its read and its registration) and `(4 ms, 14 ms)`; `(4 ms, 10 ms)` would need the clock to go back. `A` is `(TimedOut, 0, 4 ms)` exactly, since main joins it before the second step.
- No schedule of a correct build can hang: main waits only in `await_waiting`, satisfied by a registration, and in the two joins. The control's censuses agree: 0 failing of 1000 under both presets and at a second seed.
- Why OWN-3 deadlocks in some executions only: `B` has no scheduling point between its `m.lock()` and its registration's `self.clock.lock()` (`clock.rs:315`), and the model checker's mutex is unfair, so which of `A`'s retaking of the clock and `B`'s registration comes first is the scheduler's choice. T9 cannot place it: `hold_wakes` acts before `clock.take(id)` (`:362`), and the waiter's retaking of the clock after `release_wakes` is the same race. The Base has no seam between that retaking and `:377`, which is where one would have to be.
- NIT: in `lock_order` `A` waits `B_LEFT` and `B` waits `A_LEFT`; the constants are named for 4.1's roles (`:99-103`), so they read backwards here. The card pins the code verbatim.

## Ruling 1: the sampled kill against S-STORE §15 ("The interleaving harness", line 1380) and §15.1

The brief names this the question the gate exists to settle. Each clause of the section, read against what this gate ran:

1. "sampled, a stated scheduler ..., seed and number of executions, never below the floor": PCT seed `0xA4C0_0002` depth 3 and RANDOM seed `0xA4C0_0001`, 1,000 executions each, `max_steps` 10,000: the harness's own floor, unchanged.
2. "A test whose fixture's search ends within the harness card's cap ... is explored exhaustively": the condition for sampling. `check(EXHAUSTIVE, lock_order)` on the correct build answers `NotExhausted` at execution 99999, with the file's `waiter` and with a slim waiter that reads no clock. So the fixture may be sampled.
3. "the gate ... checks that every mutant the test judges fails within it": OWN-3 fails `check(PCT, ..)` at execution 11 in the test's own run, and RANDOM at execution 0 by the census. The test judges one mutant, OWN-3, and says so.
4. "that gate is shown the exploration, the step budget and the clean build passing every execution": above; 0 of 1000 failing under both presets and at a second seed.
5. "also the mutant's first failing execution, by seed and index, replayed, and how many of the executions fail": PCT seed 2764046338, index 11, replayed a `Deadlock` by `kill_evidence` and again by hand, 131 of 1000 (13.1 %); RANDOM seed 2764046337, index 0, replayed, 348 of 1000 (34.8 %); second seed 136 and 329, first at 6 and at 1, replayed. All `Deadlock`; no `Violation`, `StepLimit` or `Panic`. The card's numbers are exact.
6. "A kill that fails in fewer of them than the share card A-4c0 states with its floor is fragile ..., and its test gains a hook-steered form": the share is 5 % (`SHARE_PERCENT`). This kill is over it under both presets and at a second seed, so the section does not ask for a hook-steered form here.

So the card's stated evidence is what the spec asks of a sampled kill. What the section does not say, and the card does not claim, is that a sampled kill equals an every-execution one; a seam in `tests/harness/clock.rs` that would make it every-execution is a harness change a tests-only card may not make (Limit 1), and neither §15 nor §15.1 requires it. Not a defect, and no row from this gate for it.

§15.1's row for `t_timed_wait` (A-4c0-T) names its four mutants and its full form; this card adds a test to that binary and changes neither. No conflict.

## Ruling 2: the zero wait's own T6 order (`tests/harness/clock.rs:339-341`)

The card's suggested neighbour, T6-ZERO-INVERTED, read as its author's `mut/T6-ZERO-INVERTED.diff` has it (the real inversion: `drop(guard); let again = m.lock()..; drop(clock);`), passes the new test 3 of 3, as the card says it must, **and the whole `timed_wait` binary, 17 of 17**. `ModelEnv::timed_wait` is reached by that binary alone (`ModelEnv` is used by no other test file), so the inverted order at the zero wait is caught by nothing today. Read as the card's sentence says (`drop(guard);` before `drop(clock);`) the mutant only swaps two releases and leaves T6 intact; it passes too, as an equivalent.

- **Not this card's defect.** The confirming verdict of A-4c0-T narrowed A-4c0-T-F1 to OWN-3, "T6's order inside T5"; the first gate's follow-up named the zero wait's behaviour (SW-K16, SW-K21), not its lock order; and the card's "What the test judges" excludes it in advance, truthfully.
- **A follow-up row.** It is a gap of exactly the kind the two A-4c0-T gates made A-4c0-T-F1 for: a documented rule of the harness (T6: "nothing takes `m` while holding it") whose violation no test sees, with no code defect (`drop(clock)` does come first). A-4c0-T-F2 below.

## Follow-up

**A-4c0-T-F2 (test, non-blocking).** The zero wait's own T6 order is unpinned: `tests/harness/clock.rs:339-341` releases the clock's mutex (`drop(clock)`), then `m` (`drop(guard)`), then takes `m` back. The inversion `drop(guard); let again = m.lock().map_err(|_| Poisoned)?; drop(clock);` takes `m` back under the clock's mutex, which T6's text forbids (`:57-58`) and the comment at `:338` names, and it passes the whole `timed_wait` binary (17 of 17; gate A-4c0-T-F1, row G2). To pin it: two waiters on one mutex, one at a zero wait (`left` zero) while the other takes `m` to register, under the Base's harness, in the form of `t_timed_wait_harness_lock_order`; its census under both presets, and a seam only if the share needs one. Not for this card: its test has no zero wait, by its own text.

## NITs

- NIT: `lock_order`'s constants read backwards (above).
- NIT (the card's text, not the code): the suggested T6-ZERO-INVERTED is described as "`drop(guard);` before `drop(clock);`", which is the Base's order with two releases swapped, an equivalent; the inversion the name and the author's diff mean is the one in Ruling 2. A card sentence, never edited here.

## Notes

- Evidence: `~/.cache/nv3-review/gate-A-4c0-T-F1/`: `00-fg-extract-record.txt`, `01-fresh-gate.{cmd.sh,out,err,exit,start,end}`, `02-scope.txt`, `03-diff.patch`, `03-limit2-check.out`, `03-spec-check.txt`, `03-verdict-A-4c0-T-*.md`, `04-acceptance-{2-4,5}.txt`, `05-review-notes.md`, `mut/mutant-table.md` and `mut/<row>/` (each row's diff, build log, runs and census).
- The pre-gate report's numbers were used as hints only; every number in this verdict is this gate's own run, and they agree.
- Not re-run here: the pre-gate's seam probes (T9 with the wakes held, a test-owned gate) and its wall-time study of the OS-thread form; T9's reach is settled above by reading the harness.
- All mutants were applied to extracts only. The worktree was never edited apart from this verdict.
