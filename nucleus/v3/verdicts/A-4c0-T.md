Card: A-4c0-T
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (medium)
Gate-session: claude-code session c5962325-9191-4535-a90a-f1f0d261ef89 (T3 Code review sub-agent, confirming gate after REWORK 1, requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, ORCHESTRATOR AMENDMENT 1, the first pass, the GLM 5.4 rework nor the first verdict 71387928)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 44f4fc846bd07904ca5a58bb18fc5179556c8af2
Mutants: RW1-REV (is_none restored) -> t_timed_wait_harness_no_clock | OWN-1 -> sync_condvar_timed_poison_model | SW-K13 -> 12 harness tests | SW-K17 -> _rewait (PCT/RANDOM 1000/1000, DFS 0) | SW-K8 -> _notify_then_step (1000/1000, DFS 0) | SW-K10 -> _step_then_notify (1000/1000, DFS 0) | SW-K16 -> _zero (1000/1000 D, DFS 0) | SW-K21 -> _zero (1000/1000, DFS 0) | SW-H1 -> _notify_untimed (alone 1000/1000 D, DFS 0) | SW-H2 -> _notify_untimed (exhaustive, DFS 6; sampled 822/890 of 1000) | SW-H3 -> _notify_one_timed, _notify_untimed (1000/1000, DFS 0) | SW-H3b -> _notify_one_timed (1000/1000, DFS 0) | SW-H7 -> _notify_all_timed (1000/1000) | SW-K30 -> _rewait, _zero (1000/1000) | SW-S2 -> _notify_then_step, _notify_untimed, _notify_one_timed, _notify_all_timed (1000/1000) | own: OWN-5 -> _notify_all_timed (1000/1000) | OWN-6 UNCAUGHT (equivalent: see F1 rulings) | seam probes: T9-REL -> _notify_then_step, _step_then_notify (Deadlock); T9-NOOP -> _notify_then_step (477/204 of 1000); SW-K8/K10 without the seam 938/828 and 592/612 of 1000
Followups: A-4c0-T-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `44f4fc846bd07904ca5a58bb18fc5179556c8af2`. This is the confirming gate after REWORK 1 (verdict 71387928).
- RW-1 is fixed.
- RW-2 is closed: each of its three forms is killed in every execution.
- The T9 seam is acceptable.
- Five of the A-4c0-T-F1 items are taken and each one kills.
- What remains of A-4c0-T-F1 is OWN-3, T6's order inside T5. It is a test gap with no code defect, and it stays a follow-up.

## Gate run

The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted per GATE-PROMPT step 1, through the shallow `--no-local` clone:
- the printed scaffold id was `4abe2f0882f486bf59c9d960a20ac72cfc8a12f7`;
- there was no `EXTRACT FAILED`;
- the extract was removed afterwards.

The run was prefixed with `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, which worked. It used `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4c0-T` and the full commit id.

Verbatim (stdout; stderr was empty, 0 bytes):

```
fresh-gate: commit 44f4fc846bd07904ca5a58bb18fc5179556c8af2
fresh-gate: base 4abe2f0882f486bf59c9d960a20ac72cfc8a12f7
fresh-gate: checks passed (5083 files hashed in 1.52 s)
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

**Known load rows (FAST-TRACK §3): none.** The enforcement step, where those rows appear, was skipped. The run was green the first time, so no re-run was due and none was made.

## Scope and acceptance

- `git diff nucleus/v3-scaffold...HEAD --stat` shows the same five Touch only files plus this verdict, and no protected path.
- The rework, `71387928..44f4fc84`, touches only `tests/harness/clock.rs` (+88 −16 overall), `tests/harness/mod.rs` and `tests/timed_wait.rs`:
  - the `mod.rs` change is the RW-1 assert plus a comment in `Shuttle::condvar_wait_timeout`, and "T1 to T9" in the Shuttle doc passage;
  - all of it is inside Limit 1's allowance.
- Acceptance lines 5 to 8 pass (exit 0) on a fresh `git clone --no-local` at the commit, with `nucleus/v3-scaffold` fetched.
- Lines 1 to 4 are covered by the fresh gate's test and wasm32 steps.
- The rework adds no `unsafe`, `allow`, TODO, sleep, park, `Instant` or environment read.
- The new pub items, `hold_wakes` and `release_wakes`, have docs and return `Result`.
- The new loops are allowed by Limit 5:
  - T9's `while clock.held` is a blocking wait inside T5;
  - U's and main's loops in `notify_one_untimed` are predicate re-tests.

## RW-1

- The fix is `found.is_some()` in the else arm (`tests/harness/mod.rs`:276), so the assert now always fires when no clock is live.
- **RW1-REV** (`is_none()` restored), on a fresh extract: `t_timed_wait_harness_no_clock` FAILS with "the execution failed as Violation (a Shuttle timed wait with no live clock returned Poisoned(…)), where a panic is required". The other 12 harness tests pass.
- **OWN-1** (the first gate's: `ModelEnv::new()` deleted from the poison model) now FAILS `sync_condvar_timed_poison_model` with T1's text.
- **SW-K13** (`current()` never a clock) fails 12 harness tests, `_poison_model` included.

## RW-2

Each mutant ran on its own fresh `git archive | tar -x -m` extract, with a scrubbed copy of a pristine target. The throwaway census ran `kill_evidence(PCT)`, `kill_evidence(RANDOM)` and `check(EXHAUSTIVE)`.

| Mutant | Test failed | PCT | RANDOM | DFS |
|---|---|---|---|---|
| SW-K17 (`deadline = left`) | `t_timed_wait_harness_rewait` | 1000/1000 V, first 0, replayed, share met | 1000/1000 V, same | fails at execution 0 |
| SW-K8 (`time_out` re-marks) | `t_timed_wait_harness_notify_then_step` | 1000/1000 V, same | 1000/1000 V, same | fails at execution 0 |
| SW-K10 (`notify` re-marks) | `t_timed_wait_harness_step_then_notify` | 1000/1000 V, same | 1000/1000 V, same | fails at execution 0 |

The failure messages are:
- SW-K17: "the steps answered Some(4ms), Some(10ms) and None, where … Some(14ms) …";
- SW-K8: "A, notified before the step ended TimedOut …";
- SW-K10: "A, timed out before the notify ended Woken …".

The control (the tip, unmutated) passes all 14 non-os tests, and all 16 census lines read NO-KILL.

## Ruling: the T9 seam (held wakes, `tests/harness/clock.rs`)

**Acceptable.**

- **Touch only and Limits.**
  - `clock.rs` is a file the card creates (Limit 1).
  - No `Env` change (Limit 2).
  - Its only loop is a blocking wait inside T5 (Limit 5).
  - Presets are unchanged (Limit 6).
- **Off by default, no model-checker call when off.**
  - `held` starts `false`. Only `hold_wakes` sets it, and only the two RW-2 tests call that.
  - When `held` is false, `while clock.held` is a plain field read under the already-held clock mutex, so it makes no scheduling point.
  - The only other addition is constructing one more `ModelCondvar` in `ModelEnv::new`.
- **Limit 4 by running.** The five harness binaries that predate the card are identical before and after (below).
- **Exhaustive counts, checked by this gate.** `71387928` (code = dbf507b5) against the tip, the same tests run on prebuilt binaries:
  - `_poison_model`: 648 → 648;
  - `_notify` false and true: 1022 / 1022 → 1022 / 1022;
  - `_sleep`: 59 → 59;
  - the sampled `_steps` and `_ties` print 1000 / 1000 on both.
  - The claim holds.
- **S-STORE §15.** This is the hook-steered form the section names: "hooks place the interleaving so that the mutant fails in every execution". The sampled kills it replaces were below 1000/1000:
  - SW-K8 with `hold_wakes` made a no-op: 938 (PCT) / 828 (RANDOM) of 1000;
  - SW-K10 the same way: 592 / 612.
  - Both meet the share, but they are not every execution. With the seam, both are 1000/1000 and die at DFS execution 0.
- **Hides no real behaviour.**
  - A held waiter only delays taking its entry, which is already marked. So every held schedule is a schedule the unheld backend can reach by not running that waiter.
  - The prompt-return orders stay covered by the tests that never hold (4.2 `_notify`, `_steps`, `_ties`, and the F1 tests).
  - T9-NOOP (the seam disabled, code otherwise correct) fails `_notify_then_step` in 477 / 204 of 1000 runs, only on its exact `after == 10 ms` check: the test depends on the hook, as intended. `_step_then_notify` still passes.
  - T9-REL (`release_wakes` without its notify) deadlocks both RW-2 tests. A broken seam fails loudly.

## F1 items taken: rulings

| Item | Mutant | Kill |
|---|---|---|
| zero-length wait | SW-K16 | `_zero`: 1000/1000 D, DFS 0 |
| zero-length wait | SW-K21 | `_zero`: 1000/1000 V, DFS 0 |
| `notify_one` untimed fall-through | SW-H1 | `_notify_untimed`, alone: 1000/1000 D, DFS 0 |
| two timed waiters | SW-H3 | `_notify_one_timed`: 1000/1000, DFS 0 |
| two timed waiters | SW-H3b | `_notify_one_timed`: 1000/1000, DFS 0 |
| two timed waiters | SW-H7 | `_notify_all_timed` (sampled test): 1000/1000 |
| two timed waiters (own) | OWN-5 (`notify_all` reaches only the last) | `_notify_all_timed`: 1000/1000 |
| a step with nothing waiting | SW-K30 | `_rewait` and `_zero`: 1000/1000 |
| `Woken.timed_out()` | SW-S2 | four tests, 1000/1000 |

- **SW-H2's kill is acceptable.**
  - `t_timed_wait_harness_notify_untimed` is a `check(EXHAUSTIVE, ..)` test that ends within the cap (11,792 executions on the tip, per the implementer). An exhaustive kill visits every schedule, so failing at DFS execution 6 is a certain kill, not a sampled one.
  - Sampled, it fails in 822 (PCT) / 890 (RANDOM) of 1000, replayed, share met.
  - The miss is inherent: when U is woken spuriously but runs only after main has set the flag, it returns once, which is legal.
  - S-STORE §15's hook-steered requirement applies to kills that rest on a sampled exploration, and this kill does not.
  - It is also not a card row, so Work 6's 1000/1000 rule does not bind it.
- **OWN-6** (the untimed fall-through uses `notify_all` in place of `notify_one`) survives `timed_wait`, `latch`, `harness_selftest` and `buf_latch`.
  - It is equivalent for any correct caller: a condition variable may wake spuriously, and S-STORE §15 makes callers re-test.
  - The untimed path is unchanged from the base (Limit 4).
  - Not a defect, and no follow-up.

## Limit 4 and Limit 7

- **Limit 4.** Fresh extracts of `71387928` (whose code is `dbf507b5`) and of the tip were run with `--nocapture --test-threads=1`. The method is the first gate's `work5_cmp.py`: `finished in` removed, thread ids written `(TID)`, `mod.rs` lines mapped through difflib.
  - Results: `latch` (37 lines), `harness_selftest` (37,968), `buf_latch` (34), `wb_harness` (14) and `fs_harness` (17) are all IDENTICAL.
  - Mapped sites: only `mod.rs` 984→988 (12 times) and 1149→1153 (15 times), which are the rework's 4 added comment lines. Nothing was unmapped.
  - The first gate showed scaffold → dbf507b5 identical, so the chain holds from the scaffold to the tip.
- **Limit 7.** The tip's `timed_wait` binary finishes in 2.41 s (default threads) and 6.39 s (`--test-threads=1`), at a host load of 6 to 12.
  - The slowest single test is `t_timed_wait_harness_notify_untimed`, at 1.64 s.
  - Both are within 60 s and 30 s.

## Follow-up

**A-4c0-T-F1 (test, non-blocking; narrowed).** T6's order inside T5 is still unpinned. OWN-3, which retakes `m` before releasing the clock's mutex, survived the first gate, and the rework did not take it.
- Pinning it needs two timed waiters on one mutex, one registering while the other returns.
- The code is correct by reading (`drop(clock)` comes before `m.lock()`).
- Every other item of the first gate's A-4c0-T-F1 is closed by the rework, as above.

## NITs

- NIT: the first gate's stale-text NITs remain: `fail.rs` lines 9–10 and 211, `wb_support/mod.rs` lines 33–34, Work 8's "fails loudly, never silently", and the 2^64 ns saturation of `ModelEnv::now`. The rework was barred from `fail.rs` beyond Work 8.
- NIT: `_notify_then_step`'s exact clock check depends on T9 (T9-NOOP). That is intended, but the test's doc could say so.

## Notes

- Scratch is in `~/.cache/nv3-review/gate2-A-4c0-T/`:
  - `fg1.out` / `fg1.err`;
  - `tools/run.py` and `tools/spec.py`;
  - `results.jsonl` and `logs/<mutant>/`;
  - `counts/`, `work5/` (`cmp.out`) and `accept/`.
- All mutants were applied only to scratch extracts. The worktree was never edited apart from this verdict.
