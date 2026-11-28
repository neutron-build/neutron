Card: A-4c0-T
Class: impl
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (max)
Gate-session: claude-code session f6eb208c-0649-4b4c-b6b3-2560007fde52 (T3 Code review sub-agent, "Gate A-4c0-T (tier R, Opus max)", requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card nor ORCHESTRATOR AMENDMENT 1, nor the GLM 5.4 runner pass, the rebase or the Work 8 commit, and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: dbf507b55125aaf5c54ef50c7eac2cf9ec1ca932
Mutants: card rows 1-14 (15 forms; row 13 std and model): all caught, every named harness kill 1000/1000 under PCT and under RANDOM, replayed: 1 -> os_timeout, os_notify, poison_std | 2 -> _steps, _ties (+ _sleep) | 3 -> _steps, _notify x2, _ties (+ _sleep StepLimit, _poison_model 371/530) | 4 -> os_timeout watchdog (62.0 s) | 5 -> _steps, _notify x2, _ties, _sleep | 6 -> _steps, _ties, _sleep | 7 -> os_notify (64.1 s) | 8 -> _notify(false) | 9 -> _notify(true), _poison_model | 10 -> _steps | 11 -> _ties | 12 -> _sleep | 13 -> poison_std; _poison_model | 14 -> _steps, _notify x2, _ties, os_notify (+ os_timeout) | STEP-BACKWARD survives (equivalent, as the card states) | sweep of 66 over every changed function: 40 caught (3 sampled, share met), 14 equivalent / by design / no caller, 12 UNCAUGHT: SW-K17, SW-K8, SW-K10 (RW-2); SW-H1, H2, H3, H3b, H7, K16, K21, K30, S2 (A-4c0-T-F1) | own: OWN-1 UNCAUGHT (RW-1), OWN-2 caught, OWN-3 UNCAUGHT (A-4c0-T-F1), OWN-4 caught
Followups: A-4c0-T-F1

## Verdict in brief

**REWORK** on `dbf507b55125aaf5c54ef50c7eac2cf9ec1ca932`. Two defects block it. Both are small, and both can be fixed inside Touch only.

- **RW-1 (code).** The T1 misuse check in `Shuttle::condvar_wait_timeout` can never fire.
  - A timed wait with no live clock returns `Poisoned` instead of failing its execution.
  - As a result, `sync_condvar_timed_poison_model` passes with its clock removed.
- **RW-2 (tests).** Three forms of I-TIMED-WAIT's named mutants survive every test of the card:
  - TIMED-EARLY for a wait that begins after a clock step (SW-K17);
  - a step that overrides an earlier notify (SW-K8, a TIMED-NOTIFY-LOST form);
  - a notify that overrides an earlier timeout (SW-K10).

Everything else holds:
- The design meets I-TIMED-WAIT (ruling 1).
- The fresh gate is green on its first run.
- All 14 card rows are caught. Each named harness kill is 1000 of 1000 executions under both schedulers, and replayed.
- Limit 4 holds on all five harness binaries that predate the card (ruling 2).
- ORCHESTRATOR AMENDMENT 1 is acceptable (ruling 3).
- OP-1 to OP-4 are accepted (ruling 4).

The non-blocking test gaps are A-4c0-T-F1, which the rework may absorb.

## Gate run

The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted per GATE-PROMPT step 1, through the shallow `--no-local` clone:
- the printed scaffold id was `4abe2f0882f486bf59c9d960a20ac72cfc8a12f7`;
- there was no `EXTRACT FAILED`;
- the extract was removed afterwards.

The run went from 09:14:01 to 09:26:52, with:
- `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, which worked;
- `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4c0-T`;
- the full commit id.

Verbatim (stdout; stderr was empty):

```
fresh-gate: commit dbf507b55125aaf5c54ef50c7eac2cf9ec1ca932
fresh-gate: base 4abe2f0882f486bf59c9d960a20ac72cfc8a12f7
fresh-gate: checks passed (5082 files hashed in 1.52 s)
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

No known load or zombie row of FAST-TRACK §3 appeared: the enforcement step, where they live, was skipped. So no re-run was due.

## Scope and acceptance

- `git diff nucleus/v3-scaffold...HEAD --stat` shows five files, all in Touch only, and no protected path:
  - `src/sync.rs`: +105, −0;
  - `tests/harness/clock.rs`: new;
  - `tests/harness/mod.rs`: +149, −12;
  - `tests/timed_wait.rs`: new;
  - `tests/wb_support/fail.rs`: +22, −1.
- Acceptance lines 5–8 pass (exit 0) on a fresh `git clone --no-local` at the commit, with `nucleus/v3-scaffold` fetched beside it.
- Line 2 passes on a `git archive` extract: `test result: ok. 8 passed`.
- Lines 1, 3 and 4 are covered by the fresh gate's wasm32 and test steps, and by this gate's runs below.
- Code rules: no `unsafe`; no non-test `unwrap`, `expect` or `panic!` (every one added is inside a `#[test]` function); docs on every new pub item; no `allow` and no TODO.
- Judgment call 1, the four `use` lines in `mod.rs`, serves the backend and is accepted.

## Ruling 1: the design against I-TIMED-WAIT

The design is right. One implementation defect (RW-1) and three test gaps (RW-2) are below.

- **Never early.**
  - *Harness.* T2 registers `deadline = now + left` and requires `deadline > now`, in one critical section of the clock's mutex. T3 marks an entry *timed out* only when the new clock is at or past its deadline. `Env::now` reads that same clock.
    - Card rows 2, 3 and 14, and SW-K18 (a deadline 1 ns early), are each killed 1000/1000.
    - Every wait in the suite registers at clock 0, so a backend that drops `now +` passes (SW-K17, RW-2).
  - *Platform.* This gate traced the tip's own `timed_wait` binary with `strace`. The waiter calls `futex(FUTEX_WAIT_BITSET_PRIVATE, 0, {tv_sec=375976, tv_nsec=247123327}, …) = -1 ETIMEDOUT`:
    - the timeout is absolute;
    - there is no `FUTEX_CLOCK_REALTIME`, so it is on CLOCK_MONOTONIC (`/proc/uptime` read 375977.35);
    - CLOCK_MONOTONIC is `Instant`'s clock, which `StdEnv::now` reads;
    - the 100 ms and 1 s deadlines follow.

    So this re-confirms S-XI's trace on this build. F8 states it correctly. The run measured 1 ms → 1.164539 ms, 100 ms → 100.188245 ms and 1 s → 1.000182835 s, with 0 `Woken` returns.
- **No lost notify.**
  - The clock's mutex is held from the registration until the waiter sleeps on its own condvar. A notify or a step marks the entry, and notifies it, under that mutex. The waiter re-tests its entry under the mutex.
  - OWN-2 reopens the window by releasing the mutex between registration and sleep. Every harness test fails on it: the censuses are sampled at 56 to 628 of 1000, and the exhaustive `_notify`, `_sleep` and `_poison_model` fail too.
  - OWN-4 releases `m` before registering. `_poison_model` catches it (504 of 1000 under PCT, 238 under RANDOM, and its exhaustive run). `_notify` cannot catch it, since N awaits the registration first.
- **Forward only.**
  - `step` sets the clock to `max(clock, earliest waiting deadline)`. Only `step` writes the clock and its copy.
  - STEP-BACKWARD survives every test and all 12 censuses, as the card predicts. That is equivalent by construction:
    - T2 registers only deadlines above the clock;
    - T3 marks every entry at or below it;
    - nothing else moves the clock (row 12 pins that).
- **Ties.** `time_out` marks every due entry. Row 11 is killed 1000/1000 as a Deadlock.
- **A step below D.** B at 4 ms makes the first step stop below A's D of 10 ms. Row 10 is killed 1000/1000, and so are SW-K6 (`max` in place of `min`) and SW-K7 (`<` in place of `<=`).
- **A load-proof watchdog.**
  - The bound is `max(10 d, 60 s)` (S-XI-F1 (e)). It is received per `d` with `recv_timeout`, outside the sync layer, and it bounds failure only.
  - A correct build finishes the binary in about 1.1 to 2.1 s.
  - The floor is about 178 times the 337.7 ms of lateness that S-XI measured.
- **One clock per build.**
  - Platform: shown above.
  - Harness: `ModelEnv::now` reads an atomic copy of the clock, which `step` writes under the clock's mutex. SW-K27 (copy not written), SW-K36 (always 0) and SW-K37 (1 ns ahead) are each killed 1000/1000.
  - The copy saturates at 2^64 ns, which is a NIT.
- **A per-waiter condvar under one clock mutex.**
  - Sound, and needed. A waiter parked on the caller's condvar would have the window that OWN-2 opens, and the model checker's guard gives no way back to its mutex (hence `ModelGuard`).
  - Lock order T6: `m` first, then the clock's mutex as a leaf.
  - T5 retakes `m` only after releasing the clock's mutex. No test pins that order: OWN-3 inverts it and survives (A-4c0-T-F1).
- **Untimed calls unchanged (Limit 4).**
  - By reading: `mutex_lock`, `mutex_try_lock` and `condvar_wait` only wrap and unwrap `ModelGuard` around the same model-checker call.
  - With no registration, `condvar_notify_one` and `condvar_notify_all` reach the model checker exactly as before. Their list check is a `std::sync::Mutex` that is never held across a model-checker call.
  - By running: ruling 2.

## Ruling 2: worker ESCALATE 1 (Work 5's diff)

The comparison is sound once normalised, and the ESCALATE is resolved: no schedule differs. The two differences are not schedule state:
- (a) The OS thread id that rustc 1.99 prints in every panic header.
- (b) Two panic sites in `tests/harness/mod.rs`. Both are the same statement, `assert!(text.is_empty(), "violation: {text}")` in `drive` and in `replay`. They moved from lines 847 and 1012 to 984 and 1149 because the card adds 137 lines above them.

Neither normalisation can hide a schedule: the execution counts, the `kill_evidence` lines, and the count and order of panics all stay compared.

This gate repeated the comparison independently, on its own extracts of the base (4abe2f08) and the tip, and widened it to the two harness binaries that predate the card but are not in Work 5: A-3c's `wb_harness` and A-3c-B's `fs_harness`.
- Method: `--nocapture --test-threads=1`, `finished in` removed, thread ids written `(TID)`, and base line numbers in the changed files mapped through difflib's equal blocks, with nothing left unmapped.
- Result: `latch` (37 lines), `harness_selftest` (37,968), `buf_latch` (34), `wb_harness` (14) and `fs_harness` (17) are all IDENTICAL.
- The only mapped sites were 847→984 (12 times) and 1012→1149 (15 times): the worker's 27 pairs.

Limit: no binary in that set ever calls `notify_one`, so this evidence is blind to its untimed path (SW-H1, A-4c0-T-F1).

## Ruling 3: ORCHESTRATOR AMENDMENT 1 (TablePoison's timed wait)

**Acceptable as written. Wrapping `Shuttle` is not needed now.**
- `fail.rs` is compiled by six binaries without the harness (`fs_race`, `fs_unit`, `wb_floor`, `wb_slots`, `wb_unit`, `wb_race`), so `Shuttle` cannot be named there. Wrapping it means moving the harness, which is outside Touch only.
- Nothing calls the method. SW-F1 (answer `TimedOut` at once) and SW-F2 (skip the poison report) both pass all 12 `fs_harness` tests.
- Every return it makes is a legal timed-wait return: `Woken` is always allowed.
- PROBE-TP, a throwaway model test on `TablePoison`, confirms the doc's two operative claims:
  - a notified timed wait answers `Woken` (11 exhaustive executions);
  - one that nobody notifies is reported `Deadlock`.
- A card that needs a timed wait on `TablePoison` makes it generic over its base backend, or moves the harness.

The doc's "so the misuse fails loudly, never silently" overstates it: a timed waiter that is always notified passes with its timed-out branch never explored (NIT).

The stale A-3c-B sentences are a **NIT**, not a requirement:
- `fail.rs` lines 9–10 ("The file names neither a timed wait …");
- `fail.rs` line 211 ("A-4c0's `Shuttle` in every call, except …");
- likewise `wb_support/mod.rs` lines 33–34, which is outside Touch only.

The amendment barred any other edit to `fail.rs`. The orchestrator may widen Work 8 for them in the rework; otherwise the next card that touches those files fixes them.

## Ruling 4: OP-1 to OP-4

- **OP-1 (accepted, with its limit).**
  - T4's `notify_one` prefers the earliest-registered waiting timed waiter. That under-approximates the model checker's choice and adds no behaviour that std lacks.
  - No current consumer mixes kinds on one condvar: C-T0 v8 §6.3's parker has one waiter, and `buf` has no timed wait.
  - The sweep shows that no test pins T4 with two waiters on one condvar (SW-H2, H3, H3b, H7), nor its untimed fall-through (SW-H1). The first card that puts two waiters, one of them timed, on one condvar pins T4 there (A-4c0-T-F1).
- **OP-2 (accepted).**
  - The 60 s bounds cost time only on a failing std form: rows 4 and 7 and SW-S1/S3/S4/S5 took 62 to 65 s each.
  - The 600 s watchdog of 4.6 is reached only by a build that both loses the notify and never times out.
- **OP-3 (accepted).**
  - 4.1 and 4.3 do not end within the cap. This gate's own `check(EXHAUSTIVE, ..)` reached the cap of 100,000 on both, matching Work 7.
  - Every card kill on them is 1000/1000 and replayed.
- **OP-4 (accepted).** STEP-BACKWARD is equivalent, by the argument under ruling 1, and it survived.

## The rework

### RW-1: the no-clock check in `Shuttle::condvar_wait_timeout` (`tests/harness/mod.rs`:269–276)

The code is:

```rust
let found = clock::current();
let Some(clock) = found else {
    assert!(found.is_none(), "a Shuttle timed wait with no live clock: …");
    return Err(Poisoned);
};
```

Inside the `else`, `found` is `None`, so the assert always holds. A timed wait with no live clock releases `m` and returns `Poisoned`, which `Condvar::wait_timeout` maps to `StoreError::Poisoned("sync layer mutex after a timed wait")`.

This contradicts:
- T1 ("A `Shuttle` timed wait with no live clock fails the execution by `assert!`"), in the card and in `clock.rs`'s doc;
- the comment two lines above it.

Evidence:
- **PROBE-C1.** A model execution that waits without `ModelEnv::new()` ends `Violation: … returned Err(Poisoned("sync layer mutex after a timed wait"))`.
- **OWN-1.** `sync_condvar_timed_poison_model` with `ModelEnv::new()` deleted **passes**, census 0 of 1000 under both schedulers: the poison test passes without the clock it exists to exercise.
- **SW-K13 and SW-K14.** Making `current()` always `None`, or never setting the slot, fails `_steps`, `_notify`, `_ties` and `_sleep`, but `_poison_model` still passes.

Required:
- Make the misuse fail its execution, as T1 states. `found.is_some()` in place of `found.is_none()` is enough:
  - P2-FIXC1: the same probe then fails as `Panic` with T1's text, and the clockless poison scenario fails;
  - `cargo clippy -p nucleus-store --all-targets -- -D warnings` stays clean on that edit.
- A test pins it: for example, a `check(EXHAUSTIVE, ..)` of a clockless timed wait must fail with T1's message. The orchestrator writes its form into Work 4.

### RW-2: three named-mutant forms that no test kills (Work 4, harness form)

The module doc of `tests/timed_wait.rs` says TIMED-EARLY and TIMED-NOTIFY-LOST "fail these tests". I-TIMED-WAIT's harness clauses are "is woken timed-out by the step that reaches `D`" and "a notify before `D` ends its wait not timed-out". These three forms survive all eight tests and all twelve censuses:

- **(a) SW-K17, TIMED-EARLY after a step.** T2's `deadline = left` in place of `now + left`.
  - Every timed wait in the suite registers at clock 0, where the two agree. A wait begun at 4 ms with 4 ms left would end at once.
  - P2-REWAIT pins it: B waits 4 ms again after its first timeout, and the steps must answer 4, 8 and 10 ms. That kills it in 1000 of 1000 executions under PCT and RANDOM (Deadlock, replayed). It passes on the tip (PCT 1000, census 0/1000).
- **(b) SW-K8, a step re-marks a notified entry.** `time_out` without its `Waiting` test.
  - A notify before `D`, followed by the step that reaches `D` before the waiter returns, ends the wait timed-out: the notify is not seen.
  - Test 4.2 runs no step, and a step with nothing else waiting answers `None` without marking anything.
  - P2-RACE's notify-then-step catches it. A and B wait 10 ms, A is notified under the mutex, and one step follows. It kills the mutant at the first DFS execution, and in 416 of 1000 (PCT) and 368 of 1000 (RANDOM) executions, share met. Its exhaustive search reaches the cap on the tip, so it is sampled unless reshaped.
- **(c) SW-K10, a notify re-marks a timed-out entry.** `Clock::notify` without its `Waiting` guard.
  - A waiter that the step reaching `D` timed out returns `Woken` if a notify lands before it runs. That notify is also consumed (`notify_one` answers true), so another waiter's wake is lost.
  - P2-RACE's step-then-notify kills it at the first DFS execution. Its exhaustive search ends at 3,578 executions on the tip, so it can run `EXHAUSTIVE` (S-KAPPA).

Required: the harness form gains cases that kill (a), (b) and (c) under the card's own kill rule. The scenarios above are this gate's probes, offered as shapes; the orchestrator writes the amendment, and each new kill shows its `kill_evidence` lines.

## Mutation evidence

Method:
- Each mutant was one exact edit set, applied by this gate's runner (`tools/run.py`) to its own fresh `git archive | tar -x -m` extract of the tip, with `nucleus/v2` beside `nucleus/v3`.
- Each had its own `CARGO_TARGET_DIR`: a copy of a pristine target with every `nucleus-store` artifact deleted.
- Only the named binaries ran, at most six mutants at once.
- Every timed-harness mutant also ran an appended throwaway `gate_census` test: `kill_evidence(PCT)` and `kill_evidence(RANDOM)` on all six scenarios (`steps`, `ties`, `slept`, `notified(false)`, `notified(true)`, `timed_poison_model`).
- The control (the tip, unmutated) passed with 0 failing in all 12 censuses.
- All 272 kill census lines read "replayed" with the share met.
- No edit reached the worktree or a commit.

**Card rows.** All results are identical to the worker's RESULT, including row 3's unnamed 371/530 on `_poison_model`.

| Row | Form | Result |
|---|---|---|
| 1 | TIMED-EARLY std | os_timeout "TimedOut after 467ns, where 1ms was left"; os_notify; poison_std (1.9 s) |
| 2 | TIMED-EARLY model (`left / 2`) | `_steps`, `_ties` 1000/1000 V; `_sleep` 1000/1000 D |
| 3 | TIMED-EARLY model, at once | `_steps`, `_ties`, `_notify` ×2 1000/1000 D; `_sleep` 1000/1000 S; `_poison_model` 371/530 V |
| 4 | TIMED-NEVER std | os_timeout "the wait of 1ms has not returned by 60s" (62.0 s) |
| 5 | TIMED-NEVER model, untimed | `_steps`, `_ties`, `_sleep`, `_notify` ×2 1000/1000 D |
| 6 | TIMED-NEVER model, no fire | `_steps`, `_ties`, `_sleep` 1000/1000 D |
| 7 | TIMED-NOTIFY-LOST std | os_notify "W sent TimedOut, where Woken is required" (64.1 s) |
| 8 | TIMED-NOTIFY-LOST model, one | `_notify(false)` 1000/1000 D |
| 9 | TIMED-NOTIFY-LOST model, all | `_notify(true)`, `_poison_model` 1000/1000 D |
| 10 | STEP-WAKES-LATER-DEADLINE | `_steps` 1000/1000 V ("Some(4ms) and None") |
| 11 | STEP-WAKES-ONE-OF-TIED | `_ties` 1000/1000 D |
| 12 | SLEEP-MOVES-CLOCK | `_sleep` 1000/1000 D |
| 13 | TIMED-POISON-GUARD std / model | poison_std; `_poison_model` 1000/1000 V |
| 14 | WAIT-END-FLIPPED | `_steps`, `_ties`, `_notify` ×2 1000/1000 V; os_notify; os_timeout |
| — | STEP-BACKWARD | survives everywhere (equivalent) |

**The sweep: 66 mutants over every changed function.** Its scope:
- `WaitEnd::timed_out`, `StdPrimitives::condvar_wait_timeout` and `Condvar::wait_timeout`;
- `Shuttle`'s seven changed methods and `TimedCondvar`'s three;
- every function of `clock.rs`;
- `TablePoison::condvar_wait_timeout`.

Results:
- **40 caught.** SW-K5, SW-K19 and SW-K35 are sampled (94 to 1000 of 1000, share met). SW-H4 and SW-H12 are caught by the old suites (`harness_selftest`, `latch`, `buf_latch`).
- **14 survive as equivalent, by design, or with no caller:**
  - S8: 2× late on the platform, which only the watchdog bounds;
  - H6: `notify_all`'s two halves swapped;
  - H10: the RW-1 fix itself;
  - K12, K15, K22, K23, K29, K32, K39, K40, K41;
  - F1 and F2: no caller.
- **12 UNCAUGHT:**
  - K17, K8 and K10 → RW-2;
  - H1, H2, H3, H3b, H7, K16, K21, K30 and S2 → A-4c0-T-F1.

**The gate's own:**
- OWN-1 → RW-1.
- OWN-2 and OWN-4 are caught, as under ruling 1.
- OWN-3 survives → A-4c0-T-F1.

**Probes:**
- PROBE-C1, P2-FIXC1, P2-REWAIT(-K17) and P2-RACE(-K8, -K10): see the rework.
- PROBE-TP: see ruling 3.
- P2-W7: Work 7 re-checked, both at the cap.

## Follow-up

**A-4c0-T-F1 (test, non-blocking; the rework may absorb it).** Pin the rules of the timed-wait backend that no test reaches:
- **T4's untimed fall-through (SW-H1).** Inverting `if !c.notify_one_timed()` makes `notify_one` wake no untimed waiter. That survives `timed_wait`, `harness_selftest`, `latch` and `buf_latch`, because no harness test wakes an untimed waiter with `notify_one` and no store code calls it yet.
- **T4 with two waiters on one condvar:**
  - exactly one is woken (SW-H2: a timed and an untimed waiter both woken; SW-H3: every timed waiter woken);
  - the earliest-registered goes first (SW-H3b: the latest first);
  - `notify_all` reaches every timed waiter (SW-H7: only the first).
- **T2's zero wait** returns `TimedOut` at once without registering:
  - SW-K16 makes it park until the next step;
  - SW-K21 makes it answer `Woken`.
- **T6's order in T5** (OWN-3: `m` retaken before the clock's mutex is released). It needs two timed waiters on one mutex, one registering while the other returns.
- **T3's `None`** for a step with nothing waiting (SW-K30).
- **`WaitEnd::Woken.timed_out()`.** No test ever evaluates it: SW-S2's always-`true` survives, and the os forms reach `timed_out()` on a `Woken` return only after a spurious wake.

## NITs

- NIT: `fail.rs` lines 9–10 and 211, and `wb_support/mod.rs` lines 33–34, are stale after Work 8 (ruling 3).
- NIT: Work 8's doc, "so the misuse fails loudly, never silently", overstates it. Only a waiter that relies on its deadline deadlocks.
- NIT: `ModelEnv::now` reads `nanos(clock)`, which saturates at 2^64 ns (about 584 years), while the clock is a `Duration`. Past that point `Env::now` and the clock disagree. No test or caller comes near it.
- NIT: Work 5 as written cannot see `notify_one`'s untimed path. Its binaries never call it (ruling 2, A-4c0-T-F1).

## Notes

- Scratch, logs and tools are in `~/.cache/nv3-review/gate-A-4c0-T/`:
  - `notes.md`, the running log;
  - `fg1.{stdout,stderr,exit}`;
  - `results-*.jsonl` and `compact-all.txt`;
  - `logs/<mutant>/`;
  - `work5/`, with `tools/work5_cmp.py`;
  - `accept/`;
  - `strace-os-timeout.txt`;
  - `tools/`: `run.py`, `spec_all.py`, `spec_probes2.py` and `summarize.py`.
- Anomalies:
  - None in the gate run.
  - The worker's ESCALATE 2 (three Read files absent from its worktree) does not bear on the code.
  - The rebase evidence (`~/.cache/nv3-target/A-4c0-T-rebase/A-4c0-T/`) took Work 5 at e309efd0. Work 8 changes only `fail.rs`, which none of Work 5's three binaries compiles, and this gate's own comparison at the tip agrees.
