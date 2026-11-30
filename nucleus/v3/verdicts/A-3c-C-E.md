Card: A-3c-C-E
Class: impl
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 107f3c08-041d-4379-8c81-da7a87815292 (T3 Code review sub-agent, the independent P gate for A-3c-C-E, tier R, effort max; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; this agent wrote neither the card, its card-gate amendments E1-E5, nor any commit of the branch, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: b427f2068c2bf905a3cc66c18c92782374e61964
Mutants: each on its own fresh `git archive | tar -x -m` extract of the commit (nucleus/v2 beside nucleus/v3), a copied pristine target with nucleus-store's and nucleus-env's artifacts deleted, only the named binaries built, at most two extracts at once; each harness row as written once and as a census twice (A-4c0's census over the test's own bounds), each OS-thread row twice; a 90 s CPU-idle watchdog records OS-level hangs | card rows: 1 EXHAUST-DOUBLE-EVICT -> t_epoch_reserve_two_exhausters (i) 1000/1000 V twice; 2 EXHAUST-BLOCKING-CLAIM -> (ii) 1000/1000 V twice; 3 CLAIM-LATCHES-MAP -> t_epoch_reserve_cross HANGS at execution 0 as written and in both censuses (RW-1), with the counter read fixed in scratch 1000/1000 D twice; 4 RESERVE-PER-THREAD-ONLY (card form, pool.rs:992) -> t_epoch_reserve_floor V at execution 0 at its setup (census refused: no concurrency before the failure), consistent form 4F (also reserve.rs:369) -> 1000/1000 StepLimit twice, at W3; 5 SS06, 6 SS07 -> map_take_under_latch 1000/1000 V twice each; 7 SS11 -> map_recheck_sees_frame 1000/1000 V twice; 8 BROADCAST-FIRST-CELL-ONLY -> poison_wait_map_latch_deep 1000/1000 D twice; 9 PANIC-NO-MARK-latch -> panic_guard_exclusive_latch 1000/1000 V twice; 10 PANIC-NO-BROADCAST-latch -> same 1000/1000 D twice; 11, 11a, 11b -> panic_guard_gate_hold 1000/1000 twice each (D, V, D); 12, 12a, 12b -> panic_guard_flip 1000/1000 twice each (D, V, D); 13 PANIC-PIN-OWN, 14 PANIC-PIN-NO-BROADCAST -> survive panic_guard_pin 0/1000 twice (equivalent: TableGuard's protocol); 15, 16 -> survive panic_guard_reservation 0/1000 twice (equivalent); 17 PANIC-PIN-WITH-TABLE -> panic_guard_pin 1000/1000 V twice; 18 PANIC-RESERVATION-WITH-TABLE -> panic_guard_reservation 1000/1000 V twice; 19 PANIC-LEAFPARENT -> panic_guard_map_latch 1000/1000 V twice; 20 GATED-LOAD-UNMARKED, 21 CLIENT-LOAD-MARKS -> raise_contexts_load 2/2 each (20 also split by site: P7, read error, short read 2/2 each); 22 STARVED-UNMARKED, 23 STARVED-UNRAISED -> gated_pool_starved_marks 2/2 each; 24 LOAD-WAIT-STOP-NO-LOWER -> poison_wait_load 1000/1000 V twice; re-applied MAPPIN-KEPT -> t_pool_floor_scattered 2/2 at wb_floor.rs:157 (its setup), not at G's fourth acquisition | gate's own: OWN-A (a claim try-latches its copy's MapLeaf) -> t_epoch_reserve_cross HANGS (RW-1), 1000/1000 V with the read fixed; OWN-A2 (only a claim past a stale candidate) -> 255/1000 with the counter read before the joins, 1000/1000 V with it after them; OWN-B (a stale candidate's latch kept: two reserve latches) -> UNCAUGHT by the four ck_reserve explorations (0/1000 each) and ck_race, ck_step2, ck_unit, ck_map (A-3c-C-E-F2); SS07b (M4 (ii)'s take between drop(g) and drop(p)) -> UNCAUGHT, map_take_under_latch 0/1000 (A-3c-C-E-F1) | sweep of the changed functions: SW-P1 probe ignored -> the six panic_guard tests at execution 0, census 1000/1000 D; SW-P2 probe read first -> equivalent; SW-P2x10 -> 1000/1000 D, no abort; SW-P3 probe alone -> fs_race t_poison_before_unlatch_panic 2/2; SW-P4 probe never stored -> panic_guard_exclusive_latch 1000/1000 D, panic_guard_map_latch V; SW-F1 fail_read_at off, SW-F2 short read whole -> raise_contexts_load 2/2 each; SW-F3, SW-F4 fixture_oracle markers +1 -> every image check they reach | pristine: all 14 explorations 1000/1000, 10.9-84.6 s each alone
Followups: A-3c-C-E-F1, A-3c-C-E-F2

## Verdict in brief

**REWORK** on `b427f2068c2bf905a3cc66c18c92782374e61964`, for one defect.

- **RW-1.** `t_epoch_reserve_cross` hangs instead of failing under CLAIM-LATCHES-MAP (card row 3), the S-STORE mutant this test is §15.1's judge of.
  - The controller keeps the `counts` std mutex locked across its joins: the guard is a temporary of a struct-literal statement.
  - A released writer's `LatchTaking` then relocks that mutex on the model's single OS thread, a futex self-deadlock the model checker cannot see.
  - **The fix is one statement.** Read the counter after both joins, as Work 2 says. Applied in scratch, it turns the hang into the card's kill (1000/1000 `Deadlock` on both census runs) and makes the hook see a released writer's map latch in every execution instead of 255 of 1000. The correct build still passes.
- **Everything else holds.**
  - The fresh gate passes (`GATE EXIT=0`, scaffold 17c8758c), and the scope and the trial merge are clean.
  - The probe is test-only, ordered, never cleared, and read only inside model executions.
  - Every other named row fails in every execution of its exploration on both census runs, or is the equivalent the card expects: rows 13–16 are masked by `TableGuard`, and rows 17–18 kill them jointly.
  - Every exploration fits Limit 5 at ordinary host load.
  - Row 4 kills both in the card's one-line form (at the floor's setup) and in the consistent form, at W3 with `StepLimit` in 1000/1000 (NIT-7).
- **Follow-ups.**
  - A-3c-C-E-F1, a hook card: SS17, SE01 and SG02 (A-3c-C-C-F3's remainder) and the gate's SS07b.
  - A-3c-C-E-F2: a claim that holds two reserve latches survives every `ck_*` binary.
- **Follow-up status.**
  - A-3c-B-F2: all four items are delivered on this branch, and the routing is confirmed.
  - A-3c-C-C-F3: SS06, SS07 and SS11 are delivered. SS17, SE01 and SG02 move to F1.
  - Both close when the reworked card merges.

## 1. The gate run

- **The extract.** `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The printed scaffold id was `67bf1338223d09a1626b8bb42a8515558872241e`. No `EXTRACT FAILED` line was printed, and `$fg` was removed afterwards.
  - The scaffold then moved to `17c8758cfdac2f1a09ddd67223b31af0ca370dec` (A-3c-C-F merged: `tests/ck_step2.rs` and its verdict). That happened before the run, which is why the run's `base` line names 17c8758c.
  - `git diff --quiet 67bf1338 17c8758c -- nucleus/v3/scripts/fresh-gate.sh nucleus/v3/scripts/git-env.sh` holds, so the script that ran is also the current scaffold's.
- **The command.** It ran once, in the foreground, from `~/Workspace/neutron-v3` on the full tip id, from 09:51:53 to 10:11:35.
  - It used `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, and the scope worked.
  - It used `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-E` and `CARGO_BUILD_JOBS=4` (the host rule in the brief).
- **The output.** Stdout without the test lines is below; stderr was empty. All 107 `test result:` lines are `ok`. No known load or zombie row failed, so no step was re-run.

```
fresh-gate: commit b427f2068c2bf905a3cc66c18c92782374e61964
fresh-gate: base 17c8758cfdac2f1a09ddd67223b31af0ca370dec
fresh-gate: checks passed (5160 files hashed in 1.56 s)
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

## 2. Scope, base and the trial merge

- **Commits.** There are four commits on the base `6a8df3d1`: `5f7c41db` (Work 7, the probe), `a76ff83e` (Work 1–9), `52b25b39` (form (ii)'s install order) and `b427f206` (clippy). The runner passed on attempt 2, after attempt 1 was killed at 60 minutes.
- **Files.** The changed files are `src/poison.rs` (+71/−2), `tests/ck_reserve.rs` (+1104), `tests/ck_order.rs` (+480), `tests/fs_harness.rs` (+420), `tests/fs_unit.rs` (+187), `tests/wb_support/ckpt.rs` (+58) and `tests/wb_support/file.rs` (+36).
  - Every one is in Touch only, and no protected path is touched.
  - Acceptance lines 6 and 7 were re-run on a fresh `--no-local` clone of the tip. Both print their `ok:` lines.
- **Code rules.** `src/` gains no `unsafe`, `unwrap`, `expect` or `panic`. The new `pub fn` and the static are documented. No `allow` was added.
  - Every `unwrap` and `panic!` in the diff is inside a `#[test]` fn.
  - The production branch of `thread_panicking` (no `test-hooks`) is never built by a test build, because the self dev-dependency turns the feature on. `cargo clippy -q -p nucleus-store --lib -- -D warnings` without the feature is clean, and the gate's wasm32 step builds that branch.
- **Trial merge.** `git merge-tree --write-tree nucleus/v3-scaffold card/v3-A-3c-C-E` is clean (tree `426b62ea…`).
  - An extract of that tree builds every `nucleus-store` test target.
  - On that tree, `ck_map` passes 27 of 27 and `ck_step2` (A-3c-C-F's version) passes 28 of 28.

## 3. Host smoke and the interim Acceptance rule

- **Host smoke.** The card has no Host smoke section, so nothing was run. No code in the diff calls `systemd-run`, a bus socket or `$XDG_RUNTIME_DIR`.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** Lines 2–5 take `cargo test`'s stdout, and each greps an exact positive count equal to the tests it names: 3, 2, 8 and 2. Line 1 takes no stdout. Lines 6 and 7 grep sources and the diff's file list, and line 8 is `gate.sh`. No line is weak.

## 4. The defect: RW-1

**RW-1. `t_epoch_reserve_cross` hangs under its own S-STORE mutant, CLAIM-LATCHES-MAP (card row 3), instead of failing.**

- **Where.** `cross()` judges through a struct literal (`tests/ck_reserve.rs:729–735`):

```
let seen = Cross {
    first,
    decided,
    counts: lock(&counts).clone(),
    r_a: joined::<H, _>(a, "A"),
    r_b: joined::<H, _>(Some(b), "B"),
};
```

- **Why it hangs.**
  - The `MutexGuard` that `lock(&counts)` returns is a temporary of that `let` statement. So the std mutex `counts` stays locked while the controller joins A and then B, which are model operations that run the other tasks.
  - Every model task shares one OS thread. A `LatchTaking` fired by a released writer reaches `latch_counts` (`ck_reserve.rs:634`), which locks `counts` again on the same OS thread. That is a futex self-deadlock the model checker cannot see, so neither `Deadlock` nor `StepLimit` ends the run.
  - On the correct build nothing fires `LatchTaking` after that point, so it passes.
  - Under CLAIM-LATCHES-MAP, B's claim, once released, pins MapLeaf 1 and calls `latch_exclusive()`, which fires `LatchTaking` first.
- **Evidence.** In the gate's runs of row 3 on its own extract, the as-written test and both census runs hung at execution 0, on the deterministic schedule of seed `0xA3CE_0003`. Each run stopped after 0.03–0.06 s of CPU; the first run's test thread was read parked in `futex_do_wait`. The gate's watchdog killed each run after 90–95 s idle.
- **What it breaks.**
  - Card Limit 4: "a harness kill fails in every execution of its exploration".
  - S-STORE §15, "The step budget": "a mutant that waits or retries without bound fails the test and never hangs it".
  - Work 2: the counter is read "when both writers have ended". Here it is read before B's join.
  - The test's own doc on `latch_counts` (`ck_reserve.rs:626–628`): "a std mutex that no facade operation runs inside".
  - Row 3 is therefore not caught as the card requires. That is an uncaught named mutant (FAST-TRACK §2), and §15.1 makes this test that mutant's judge on A-3c.
- **Fix.** Read the counter in a statement of its own after both joins, as Work 2 says:

```
let r_a = joined::<H, _>(a, "A");
let r_b = joined::<H, _>(Some(b), "B");
let counts = lock(&counts).clone();
```

  - This holds no std lock across a model operation.
  - It makes the hook see B's claim as well as A's. Read before the joins, the counter sees a released writer's map latch only when the scheduler happens to run that writer first (see OWN-A2).
- **The fix, applied in scratch to a fresh extract (not committed):**

| Counter read | Row 3 (CLAIM-LATCHES-MAP) | OWN-A (both claims try-latch) | OWN-A2 (only B's claim, after its release) | Correct build |
|---|---|---|---|---|
| As built: in the statement that joins | **HANG** as written and in both censuses | **HANG** ×3 | not run | passes 1000/1000 |
| Before the joins, its own statement | D at exec 0; 1000/1000 D on both censuses | V at exec 0; 1000/1000 V | **255/1000** V (sampled) | passes 1000/1000 (45.5 s) |
| After both joins (the fix) | D at exec 0; 1000/1000 D | not run | V at exec 0; 1000/1000 V | passes 1000/1000 (52.1 s) |

Nothing else in the diff holds a std lock across a model operation. The cross and floor hooks release their locks before they call the pauser, and the floor variant reads `highest` in statements of its own (lines 1040 and 1082).

## 5. The probe in `src/poison.rs` (Work 7; focus 1)

- **Test-only.** `PANIC_PROBE` and `set_panic_probe_for_tests` exist only under `#[cfg(feature = "test-hooks")]` (three cfg lines). Without the feature, `thread_panicking` is `let panicking = std::thread::panicking(); … let answered = panicking; answered`, the same answer as before. Clippy is clean on that branch, and the wasm32 step builds it.
- **Order.** `std::thread::panicking()` is read first, and the function returns `true` before it locks the probe (poison.rs:355–360). So a thread that is really unwinding never reaches the probe.
- **Never cleared.** The only caller is `panic_test` (fs_harness.rs:1800), and it passes `Some(panic_probe)`. Nothing passes `None`.
- **Read only inside a model execution.** The probe is installed only in the `fs_harness` binary.
  - All 19 of that binary's tests run their pool code inside a `check` body.
  - shuttle-engine 0.1.8 tears down a failed execution inside `EXECUTION_STATE` (execution.rs:204–206). A force-unwound task there has `std::thread::panicking()` true, which returns before the probe.
  - Every other binary leaves the probe `None`, so the probe is never called there.
  - The gate's census runs drove 16 failing `fs_harness` forms (rows 8–12 with 11a/b and 12a/b, rows 17–19 and 24, and sweep P1, P4 and P2x10) through about 30,000 failed-execution teardowns, with no abort and no double panic.
- **No panic under the harness.** `drop_as_panicking` sets a `shuttle::thread_local!` flag on the controller's task, drops one guard, and clears the flag. Nothing panics.
- **§15, "through no other" sync layer.** `PANIC_PROBE` is a `std::sync::Mutex` in store code. It is test-only, and it is never held across a scheduling point:
  - the probe reads a `shuttle::thread_local!`;
  - `LocalKey::with` reaches `ExecutionState::with`, which does not switch (shuttle-engine `thread_support.rs`, `try_with_slot`).
  - So no model task can block on it, and it orders nothing a schedule depends on. Accepted as the card prescribes; see NIT-1.
- **The sweep of the two changed functions.**

| Id | Edit | Result |
|---|---|---|
| SW-P1 | `thread_panicking` ignores the probe | all six `panic_guard_*` tests fail at exec 0; census 1000/1000 D |
| SW-P2 | the probe read first (`probe() \|\| panicking`) | equivalent: no test has a thread that unwinds and reads the probe |
| SW-P2x10 | SW-P2 with row 10 (a deadlocking kill) | D at exec 0 and 1000/1000 D, no abort or double panic in teardown |
| SW-P3 | the probe alone (`std::thread::panicking()` dropped) | `fs_race::t_poison_before_unlatch_panic` fails 2/2 (R gets `Poisoned`, not `Stopped(InternalError)`) |
| SW-P4 | `set_panic_probe_for_tests` stores nothing | `panic_guard_exclusive_latch` 1000/1000 D; `panic_guard_map_latch` V |

## 6. The harness tests: bounds, time and discipline (focus 2)

- **Exploration.** Every new harness test states `Explore::Pct { seed, depth: 3, executions: 1000 }` at its card seed.
  - `ck_reserve.rs` and `ck_order.rs` const-assert `DEPTH == FLOOR_PCT_DEPTH && EXECUTIONS == FLOOR_EXECUTIONS`.
  - The `fs_harness` tests use the file's `bounds`: depth 3 and `EXECUTIONS` 1000.
  - Every `#[test]` asserts `report.executions == 1000`.
- **Step budget.** `MAX_STEPS` is 100,000 in `ck_reserve.rs` and `ck_order.rs`, and the file's 200,000 in `fs_harness.rs`, as Limit 5 states.
- **The clean build passes every execution** of all 14 explorations (13 tests; `t_epoch_reserve_two_exhausters` makes two): in the fresh gate, and in the gate's own pristine runs below.
- **Time** (Limit 5: within 120 s per harness exploration). Each test ran alone (`--exact --test-threads=1`) on a pristine extract of the tip, in the debug profile. The time is the harness's own per-`check` figure; the host's 1-minute load at each run's start is given in parentheses (the fresh gate, the gate's own mutant runs and other sessions shared the host).

| Exploration | Seed | Step budget | Alone, gate scope (host load) | Other runs (load) |
|---|---|---|---|---|
| `t_epoch_reserve_two_exhausters` (i) | `0xA3CE_0001` | 100,000 | 40.6 s (6.6) | 52.0 s (≈8), 55.1 s (7.3) |
| `t_epoch_reserve_two_exhausters` (ii) | `0xA3CE_0002` | 100,000 | 35.2 s (6.6) | 46.1 s, 37.1 s |
| `t_epoch_reserve_cross` | `0xA3CE_0003` | 100,000 | 69.7 s (4.3) | 90.1 s (≈8), 49.3 s (6.4) |
| `t_epoch_reserve_floor` | `0xA3CE_0004` | 100,000 | 84.6 s (8.0) | 76.5 s, 73.1 s |
| `map_take_under_latch` | `0xA3CE_0011` | 100,000 | 57.8 s (9.0) | 97.0 s (≈10), 103.7 s (5.2), 31.0 s (11.8; 30.96 s CPU) |
| `map_recheck_sees_frame` | `0xA3CE_0012` | 100,000 | 49.9 s (9.0) | 50.1 s (≈10), **120.6 s (34.0)** |
| `poison_wait_load` | `0xA3CB_0101` | 200,000 | 14.7 s | 35.9 s |
| `poison_wait_map_latch_deep` | `0xA3CB_0108` | 200,000 | 11.3 s | 20.2 s |
| `panic_guard_exclusive_latch` | `0xA3CB_0211` | 200,000 | 10.9 s | 17.7 s |
| `panic_guard_pin` | `0xA3CB_0212` | 200,000 | 10.9 s | 18.5 s |
| `panic_guard_reservation` | `0xA3CB_0213` | 200,000 | 20.9 s | 29.3 s |
| `panic_guard_gate_hold` | `0xA3CB_0214` | 200,000 | 21.5 s | 118.7 s (≈19), 17.0 s (6.8) |
| `panic_guard_flip` | `0xA3CB_0215` | 200,000 | 45.1 s | 42.9 s, 47.8 s (19.7) |
| `panic_guard_map_latch` | `0xA3CB_0216` | 200,000 | 15.9 s (21.5) | 16.4 s |

- **The timed run.** In the gate-scope run, each process's CPU time equalled its wall time: the tests are CPU-bound.
- **The fresh gate's own run** (tests in parallel, CPU weight 10000): `ck_reserve` took 80.34 s, `ck_order` 33.76 s and `fs_harness` (19 tests) 102.54 s.
- **The non-harness tests** (Limit 5's 30 s): `raise_contexts_load` takes 0.11 s and `gated_pool_starved_marks` 0.03 s.
- **Ruling: within budget at ordinary load.** The slowest exploration is the floor variant at about 85 s, a 1.4× margin.
  - Shared-host contention swings the same exploration 2–4×. At a load of 34 from other sessions, `map_recheck_sees_frame` took 120.6 s, which is reported here as Limit 5 asks; no bound was changed.
  - The worker's "146.6 s / 342.5 s" for `ck_order` is the same effect.

- **No clock.** Acceptance line 6's grep is clean on a fresh clone. It covers the four test files and the lines `wb_support/` adds.
- **No thread identity.** The checks are counts per key (the cross variant) and per-task `shuttle::thread_local!` state (the floor variant's held-latch count and the panic tests' flag).
- **Controllers.** Each controller records at its pauses, releases every pause, joins every thread, and only then judges, with one exception: RW-1.
  - A first event other than the expected one is recorded. The controller waits for no second expected event after it.
  - Form (ii)'s deciding loop is bounded by a count (`BOUND` 16).
  - The fs_harness tests follow that file's existing style (an early `?` return on an unexpected first event). Under the harness that fails the execution and cannot hang it.
- **The floor variant (card, For the gate).** Each point was confirmed by the test's own checks on every execution, and by an instrumented run (scratch only):
  - the setup leaves index 0 the youngest copy (`copy_at(0, Lpid(1), R − 1)` and `copy_at(1, Lpid(2), 0)` are asserted);
  - C's pause holds exactly one reserve frame, its own index 0;
  - under row 4 the run ends in `StepLimit` at W3, after the three arrivals as stated.

- **The instrumented run.** In scratch only, the floor's hook records the firing task's held-latch count at each `Step2CopyWrite`, and the controller writes a line when it spawns W3.
  - **Correct build** (as written and as a census): 1000 × `Step2CopyWrite(Lpid(1))` on a task holding 1 reserve latch, 1000 × W3 spawned after the three arrivals, and 0/1000 failing.
  - **Form 4F:** 1000 × each line, and 1000/1000 `StepLimit`.

## 7. Mutation evidence

**Method.**
- **Extracts.** Each row ran on its own fresh `git archive | tar -x -m` extract of the commit, from the main repository's objects, with `nucleus/v2` beside `nucleus/v3`.
- **Targets.** Each extract got a copy of a pristine target with `nucleus-store`'s and `nucleus-env`'s artifacts deleted. Only the named test binaries were built (`CARGO_BUILD_JOBS=4`), and at most two extracts ran at once.
- **Harness rows.** Each harness row ran three times:
  - **as written:** the named test with `--exact`, as the card states it, ending at its first failing execution;
  - **twice as a census** of the same exploration (A-4c0's `census`, same bounds), counting every failing execution by class.
  - The census came from a scratch-only switch in the extract's `tests/harness/mod.rs` that runs `census` in place of `check`. It also prints each exploration's time and turns off shuttle's failure printing.
- **OS-thread rows** (20–23, MAPPIN-KEPT) ran twice with `--exact`.
- **Watchdog.** A watchdog killed any test process whose CPU time stood still for 90 s: an OS-level hang the model checker cannot see. Such a run is recorded as HANG, never as a failure.
- **Cleanup.** Every extract and target was deleted after its row.

In the table, "V/D/S" means `Violation`/`Deadlock`/`StepLimit`, and "exec 0" is the first failing execution's index at the card seed. `Pct` depth 3 and 1,000 executions throughout.

| Row | Named test | As written | Census 1 | Census 2 |
|---|---|---|---|---|
| 1 EXHAUST-DOUBLE-EVICT | `t_epoch_reserve_two_exhausters` (i) | V, exec 0: B's call is K8's `Internal` ("carries kind Leaf and id 0x6") | 1000/1000 V | 1000/1000 V |
| 2 EXHAUST-BLOCKING-CLAIM (OWN-D's form) | `…two_exhausters` (ii) | V, exec 0: deciding `Seen(LatchQueued, Lpid(0), FrameId(41))` | 1000/1000 V | 1000/1000 V |
| 3 CLAIM-LATCHES-MAP | `t_epoch_reserve_cross` | **HANG** at exec 0 (std futex; killed) | **HANG** | **HANG** |
| 4 RESERVE-PER-THREAD-ONLY (card form: `pool.rs:992` only) | `t_epoch_reserve_floor` | V, exec 0, at the setup: `reserve_info` is `frames 5, free 2` (see below) | refused by shuttle: no concurrency before the failure | same |
| 4F (consistent form: also `reserve.rs:369`) | `t_epoch_reserve_floor` | S, exec 0, at W3 | 1000/1000 S | 1000/1000 S |
| 5 SS06 | `map_take_under_latch` | V, exec 0: `reserve_find` = `Some(0)` | 1000/1000 V | 1000/1000 V |
| 6 SS07 | `map_take_under_latch` | V, exec 0: `Some(0)` | 1000/1000 V | 1000/1000 V |
| 7 SS11 | `map_recheck_sees_frame` | V, exec 0: deciding `Seen(MapRecheckLooked, MapLeaf(1))` | 1000/1000 V | 1000/1000 V |
| 8 BROADCAST-FIRST-CELL-ONLY | `poison_wait_map_latch_deep` | D, exec 0 | 1000/1000 D | 1000/1000 D |
| 9 PANIC-NO-MARK-latch | `panic_guard_exclusive_latch` | V, exec 0: a second `LoadParked` | 1000/1000 V | 1000/1000 V |
| 10 PANIC-NO-BROADCAST-latch | `panic_guard_exclusive_latch` | D, exec 0 | 1000/1000 D | 1000/1000 D |
| 11 PANIC-GATEHOLD | `panic_guard_gate_hold` | D, exec 0 | 1000/1000 D | 1000/1000 D |
| 11a (the mark removed) | `panic_guard_gate_hold` | V, exec 0: a second `LoadParked` | 1000/1000 V | 1000/1000 V |
| 11b (the closing broadcast removed) | `panic_guard_gate_hold` | D, exec 0 | 1000/1000 D | 1000/1000 D |
| 12 PANIC-FLIPGUARD | `panic_guard_flip` | D, exec 0 | 1000/1000 D | 1000/1000 D |
| 12a | `panic_guard_flip` | V, exec 0: a second `LoadParked` | 1000/1000 V | 1000/1000 V |
| 12b | `panic_guard_flip` | D, exec 0 | 1000/1000 D | 1000/1000 D |
| 13 PANIC-PIN-OWN | `panic_guard_pin` | passes | 0/1000 (equivalent) | 0/1000 |
| 14 PANIC-PIN-NO-BROADCAST | `panic_guard_pin` | passes | 0/1000 (equivalent) | 0/1000 |
| 15 PANIC-RESERVATION-OWN | `panic_guard_reservation` | passes | 0/1000 (equivalent) | 0/1000 |
| 16 PANIC-RESERVATION-NO-BROADCAST | `panic_guard_reservation` | passes | 0/1000 (equivalent) | 0/1000 |
| 17 PANIC-PIN-WITH-TABLE (13 + 9) | `panic_guard_pin` | V, exec 0: a second `LoadParked` | 1000/1000 V | 1000/1000 V |
| 18 PANIC-RESERVATION-WITH-TABLE (15 + 9) | `panic_guard_reservation` | V, exec 0 | 1000/1000 V | 1000/1000 V |
| 19 PANIC-LEAFPARENT | `panic_guard_map_latch` | V, exec 0: "W succeeded" | 1000/1000 V | 1000/1000 V |
| 20 GATED-LOAD-UNMARKED | `raise_contexts_load` | 2/2: gated `NoHome` marked `None` | — | — |
| 21 CLIENT-LOAD-MARKS | `raise_contexts_load` | 2/2: client `NoHome` marked `DataCorrupted` | — | — |
| 22 STARVED-UNMARKED | `gated_pool_starved_marks` | 2/2: gated, marked `None` | — | — |
| 23 STARVED-UNRAISED | `gated_pool_starved_marks` | 2/2: gated, marked `None` | — | — |
| 24 LOAD-WAIT-STOP-NO-LOWER | `poison_wait_load` | V, exec 0: L's old frame counts 1 pin | 1000/1000 V | 1000/1000 V |
| MAPPIN-KEPT (A-3c's, re-applied) | `wb_floor::t_pool_floor_scattered` | 2/2 at `wb_floor.rs:157`, the setup (free 27 ≠ 89), not at G's fourth acquisition (as verdict A-3c-C recorded) | — | — |

**Row 20 split by site.** Each split mutant raises only one site with `Context::ClientRead`: P7 (SW-R019), the read error (SW-R021) or the short read (SW-R022). Each fails `raise_contexts_load` 2/2 at its own case ("a gated pin of a page damaged by NoHome / ReadError / ShortRead … marked None").

**Row 4.** The card's form changes only the frames the open sets apart (`pool.rs:992`). The reserve's own slot table is still sized from `sizing.r_epoch` (`Reserve::new`, `reserve.rs:369`), so the store reports a reserve of 5 frames, 2 of them free, over 3 frames set apart.
- The floor variant's setup check (`full(&pool, r)`) refuses that state at execution 0, before any thread exists. Shuttle then refuses a census ("test closure did not exercise any concurrency"). The setup is single-threaded, so it fails in every execution trivially.
- With both sites at `threads` (form 4F, S-STORE's wording: "the open sizes the reserve as `threads` frames"), the test fails as the card says: `StepLimit` in every execution.
- An instrumented run (scratch only) shows, in all 1000 executions of both the correct build and 4F:
  - W3 spawned after the three arrivals;
  - C's `Step2CopyWrite` firing on a task that holds exactly 1 reserve latch.
- So under RESERVE-PER-THREAD-ONLY the run ends at W3, not earlier. The card's row 4 should name both sites (NIT-7).

**The gate's own mutants.**

| Id | Edit | Result |
|---|---|---|
| OWN-A | K10 takes the copy's MapLeaf latch with a try (never blocks) | as written and both censuses **HANG** (RW-1); with the counter read fixed (scratch), V in 1000/1000: `{MapLeaf(2): 2, MapLeaf(1): 1}` |
| OWN-A2 | only a claim that met a stale candidate try-latches its MapLeaf | read before the joins (guard released): **255/1000** (sampled; B's claim runs after its release); read after the joins: 1000/1000 V (as written: V at exec 0) |
| OWN-B | a stale candidate's latch is kept while the claim goes on (two reserve latches held) | survives all four ck_reserve explorations (0/1000 each), see A-3c-C-E-F2 |
| SS07b | M4 (ii)'s take after `drop(g)`, before `drop(p)` | survives `map_take_under_latch` (0/1000), see A-3c-C-E-F1 |
| 03 + the counter read fixed (scratch) | row 3 with RW-1 fixed: before the joins / after the joins | D exec 0; 1000/1000 D on both censuses / D exec 0; 1000/1000 D |
| correct build + each fix | the fixes alone | the read before the joins passes 1000/1000 (45.5 s); the read after them passes 1000/1000 (52.1 s) |

**Sweep of the changed functions** (`thread_panicking`, `set_panic_probe_for_tests`, `WbFile::read_at` and its two switches, `fixture_oracle`):

| Id | Edit | Result |
|---|---|---|
| SW-P1 | the probe ignored | all six `panic_guard_*` fail at exec 0 (five D, `map_latch` V); census of `exclusive_latch` 1000/1000 D |
| SW-P2 | the probe read first | equivalent: the six panic tests and both `fs_race` real-panic variants pass |
| SW-P2x10 | SW-P2 with row 10 | D at exec 0; 1000/1000 D, no abort (shuttle tears down inside the execution, so even a probe-first read there is answered: the order is a safety margin, not observable here) |
| SW-P3 | the probe alone | `fs_race::t_poison_before_unlatch_panic` fails 2/2 (R gets `Poisoned(..)` XX000, not `Stopped(InternalError)`); the panic tests pass |
| SW-P4 | `set_panic_probe_for_tests` stores nothing | `panic_guard_exclusive_latch` D exec 0 and 1000/1000; `panic_guard_map_latch` V |
| SW-F1 | `fail_read_at` never fails | `raise_contexts_load` fails 2/2 ("the pin succeeded") |
| SW-F2 | `short_read_at` reads the whole page | `raise_contexts_load` fails 2/2 |
| SW-F3 | `fixture_oracle`'s dirty-page marker + 1 | the three `ck_reserve` tests fail their image check at exec 0; `map_take_under_latch` (no dirty page) passes |
| SW-F4 | `fixture_oracle`'s MapLeaf marker + 1 | cross, floor and `map_take_under_latch` fail their image check at exec 0 |

## 8. Rows 13–16, Pin and FrameReservation (focus 3)

- **Masked, as the card and its card gate say.** `Pin::drop` and `FrameReservation::drop` reach the table only through `lock_table_or_stop` (`frame.rs:701` and `1192`).
- **On success that returns a `TableGuard`.** Its fields drop in this order:
  - `MarkOnDrop` marks if the thread is panicking, before the table mutex is released;
  - the mutex is released;
  - `FireOnDrop` fires, silent while panicking;
  - `BroadcastOnDrop` broadcasts, after the release.
- **On a poisoned table mutex,** `lock_table_or_stop` raises XX000 (the mark) and broadcasts before the early return.
- **What an observer could see.** Everything it could see between the inline mark's place and `TableGuard`'s mark (the count, `became_unheld`'s notify) needs the table mutex, so the inline mark adds nothing. The inline broadcast repeats `TableGuard`'s, which comes after the drop's only release.
- **No path a test can reach unmasks them.**
  - The gate's census bears this out: rows 13–16 survive their tests in every execution on both runs.
  - Rows 17 and 18 each add row 9. With no mark anywhere, `TableGuard`'s broadcast wakes W with no mark, and they fail in every execution (§7).
  - So SW-T006, T007, B014 and B015 close as equivalent, not as kills.

## 9. A-3c-C-C-F3: the map phase's contention-only orders (focus 4)

- **SS06 and SS07: `map_take_under_latch`.**
  - C's pause at `Unpinned(MapLeaf(1))` comes from `pin_resident`'s `Pin::counted` drop (`frame.rs:732–733`). That is after `drop(g)` and `drop(p)`, so C holds nothing there.
  - On the correct build the take has already happened (`step2.rs:1087`) when C pauses. Under SS06 (the take dropped) it never happens. Under SS07 (the take after `drop(g); drop(p);`) it happens only after the pause.
  - So the pause holds C between the two steps SS07 swaps.
  - Under both, W's first touch finds MapLeaf 1 untaken, because `taken_to` is a watermark at 1. W copies it, and the controller reads `reserve_find` = `Some(0)`.
- **SS11: `map_recheck_sees_frame`.**
  - C is held at `MapSourceSlot`, holding nothing. W is held at `DrawCandidate` with MapLeaf 1's exclusive latch and its frame in the table, and its copy not yet installed.
  - That state sits between the re-check's two looks (the frame at `step2.rs:1175`, then the reserve).
  - On the correct build the deciding event is C's `LatchQueued(MapLeaf(1))` in every execution. Under SS11 it is `MapRecheckLooked` in every execution.
- **Every pause arrived as stated in every execution.** On the correct build, any other first event is a recorded failure, and both tests pass 1000 of 1000.
- **The three orders left: the card's ruling stands.**
  - **SS17** (the null base's list look, `step2.rs:1144` onward) needs a pause point under `I`'s latch at the start of the null-base arm, before its `reserve_find`.
  - **SE01** (E6's early `listed` read, `evict.rs:420`) needs a pause point in `set_mapleaf_ref` after `leaf_parent` and before `parent.cell.with`.
  - **SG02** (`set_image_ref`'s root re-read, `cmap.rs:1290`) needs a pause point after the unlatched `cmap.root()` and before `node.cell.with`.
  - No existing hook lies where any of these would hold the thread. `MapLatchParked` fires under the cell's mutex, so it cannot pause one.
  - Each is a test-only pause point under `src/`, which Limit 1 keeps out of this card. They belong to one hook card.
- **One more for that card, the gate's own SS07b.** The take moved between `drop(g)` and `drop(p)` (after the latch, before the pin) survives `map_take_under_latch` in every execution, because C's pause comes after `drop(p)`.
  - A pause point after M4 (ii)'s `drop(g)` and before `drop(p)` would kill SS07 and SS07b together.
  - No `ck_*` test places it today: no hook fires on a page latch's release.

## 10. Follow-up status

- **A-3c-B-F2 (verdict A-3c-B, 87fb6a85).**
  - **Routing confirmed.** That verdict names "the next card that edits `tests/fs_harness.rs`, `fs_race.rs` or `fs_unit.rs`, A-3c-C or A-4c at the latest". This card is A-3c-C's fifth part and edits two of them. A-4a-B's one-row edit of `fs_unit.rs` did not take it.
  - **All four items are delivered on this branch** and judged in §7. Each harness kill fails every execution, and each OS-thread kill fails 2/2:
    1. `poison_wait_map_latch_deep` (OWN-3, row 8);
    2. the six `panic_guard_*` tests (SW-T001, T002, T004, T005, T008, B001 as kills; T006, T007, B014 and B015 equivalent, killed jointly as rows 17 and 18);
    3. `raise_contexts_load` and `gated_pool_starved_marks` (SW-R019, R021, R022, X014, R224; rows 20–23);
    4. `poison_wait_load`'s count (OWN-8, row 24).
  - **It closes when this card merges.** None of its tests is touched by RW-1.
- **A-3c-C-C-F3 (as verdict A-3c-C-D narrowed it).**
  - **Delivered on this branch for SS06, SS07 and SS11.** Each is a forced kill, failing 1000 of 1000 on both census runs.
  - **SS17, SE01 and SG02 stay open.** They have no variant on this code without new test-only pause points under `src/`. They move, with the gate's SS07b, to A-3c-C-E-F1, the hook card.
  - **A-3c-C-C-F3 closes when this card merges.**

## NITs (no follow-up card, no re-gate of their own)

- NIT-1 (`poison.rs:361–364`): `thread_panicking` calls the probe while it holds `PANIC_PROBE`'s guard, which lives to the end of the block. `set_panic_probe_for_tests`'s doc says the mutex "is held only across one store, so nothing under it can panic", but the read side holds it across a call into test code. Today that is harmless:
  - the probe reads a shuttle thread-local and neither switches nor panics inside an execution;
  - a poisoned mutex is read through `into_inner`.
  - Copying the pointer out first (`let probe = *PANIC_PROBE.lock().unwrap_or_else(PoisonError::into_inner);`) would make the doc true. It would also mean a future probe with a scheduling point could never hold a std mutex across a model switch (§15's "through no other").
- NIT-2 (`poison.rs:310`): `PANIC_PROBE`'s doc says it is "read once per guard drop". It is also read at every `Pool::fire` of a `test-hooks` build, that is, at every hook point of every test binary (as `None` outside `fs_harness`).
- NIT-3 (`ck_reserve.rs:245`, `907`; `ck_order.rs:235`, `352`): `assert_eq!(min_f(3), 46)` runs inside model executions. If the geometry ever changed, the test would panic under the harness (Limit 4; S-STORE §15, SF-B9). Returning `Err`, as the reserve-shape check in `fixture` does, keeps to the rule.
- NIT-4 (`fs_harness.rs`, the docs of `panic_guard_exclusive_latch`, `panic_guard_gate_hold` and `panic_guard_flip`, and card Work 7's last sentence): a broadcast without a mark does not leave W parked in `Deadlock`. W wakes, re-tests, re-parks, and reports a second `LoadParked`, which the controller records as a `Violation`. Rows 9, 11a and 12a fail in every execution as `Violation`; rows 10, 11, 11b, 12 and 12b fail as `Deadlock`. The kills hold; the words are off.
- NIT-5 (`wb_support/file.rs:66`): `injected`'s doc still says "of a failed write or `set_len`"; it now also makes the read fault. Card Work 8 says "the next read at that offset fails", but the switch fails every read there while it is set, as `fail_write_at` does. That is harmless for one pin per fresh fixture.
- NIT-6 (process): the worker's RESULT reports no mutant applied (Work 11 not done: "NONE APPLIED IN THIS ATTEMPT"), and Limit 5's times "NOT CONFIRMED". This gate ran every row and measured every exploration (§6, §7).
- NIT-7 (card row 4): the row names one site, the frames the open sets apart (`pool.rs:992`). The reserve's slot table is sized from `sizing.r_epoch` too (`Reserve::new`, `reserve.rs:369`). So the row's one-line form gives a reserve of 5 slots over 3 frames, and the floor variant refuses that at its setup, before W3 exists.
  - The form S-STORE's words describe ("the open sizes the reserve as `threads` frames") changes both. It fails at W3 with `StepLimit` in every execution, as the card predicts.
  - The test is right either way; the row should name both sites.
- NIT-8 (card, "Card evidence re-applied"): MAPPIN-KEPT does not fail at G's fourth acquisition. It fails at `t_pool_floor_scattered`'s setup (`wb_floor.rs:157`, free 27 ≠ 89), as verdict A-3c-C recorded.

## Follow-ups

- **A-3c-C-E-F1 (a hook card; tier R; test-only seams under `src/`; for the orchestrator to open).** A-3c-C-C-F3's three remaining orders, and the gate's SS07b, have no forcing variant on this code.
  - Each needs a test-only pause point: a `HookPoint` fired only under `test-hooks`, where a pause holds the thread between the two steps the edit swaps:
    - **SS17:** under `I`'s latch at the start of M4's null-base arm, before its `reserve_find` (`step2.rs:1144` onward);
    - **SE01:** in `set_mapleaf_ref`, after `leaf_parent` and before `parent.cell.with` (`cmap.rs:739`);
    - **SG02:** in `set_image_ref`, after the unlatched `cmap.root()` (`cmap.rs:1277`) and before `node.cell.with`;
    - **SS07b:** in M4 (ii), after `drop(g)` and before `drop(p)` (`step2.rs:1087–1090`).
  - A harness variant per order then pauses there, and its edit fails in every execution, as `map_take_under_latch` and `map_recheck_sees_frame` do here.
  - A-3c-C-C-F3 closes at this card's merge; its remainder lives here.
- **A-3c-C-E-F2 (a test gap; the next card that edits `tests/ck_reserve.rs`, or A-7a's CLAIM-DEPTH-TWO row).**
  - **The gap.** OWN-B survives every `ck_*` binary: a claim that keeps its stale candidate's latch while it claims the next copy, so that one thread holds two reserve latches. That covers the four `ck_reserve` explorations at 0/1000 each, plus `ck_race`, `ck_step2`, `ck_unit` and `ck_map`.
  - **Why it matters.** S-STORE §5.6 says a reserve frame's latch "is held only by such a re-check or by a draw", and R-1-memory §4.3's bound counts one claim per thread.
  - **Why the floor's counter misses it.** That counter is the only check of "no thread holds two reserve frames' latches at once", and its scenario never takes a stale or latched candidate.
  - **The fix.** Install the floor's per-task held-latch counter in form (i) and the cross variant, whose B meets a stale candidate, and in form (ii), whose B meets a latched one. Assert that the highest is 1.
  - The orchestrator may fold this into the rework, since it touches the same file and costs one hook wrapper.
