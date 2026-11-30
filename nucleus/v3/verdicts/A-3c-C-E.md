Card: A-3c-C-E
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session d943a495-b31e-4a04-97e2-8dd0b5d480c2 (T3 Code review sub-agent, the narrow confirming P gate for A-3c-C-E's rework, tier R; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; this agent wrote neither the card, its rework amendments, nor any commit of the branch, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: a8d0659d01561b895ce3e2ed1dfc58ca371d9fae
Mutants: each on its own fresh `git archive | tar -x -m` extract of a8d0659d (nucleus/v2 beside nucleus/v3), a copied pristine target with nucleus-store's and nucleus-env's artifacts deleted, only the named binary built, at most two extracts at once, each deleted after; harness rows as written once plus census runs (A-4c0's census over the test's own bounds); a 90 s CPU-idle watchdog for OS-level hangs (it never fired) | 3 CLAIM-LATCHES-MAP -> t_epoch_reserve_cross D at exec 0 (0.1 s), 1000/1000 D twice, no hang (RW-1 closed); 1 EXHAUST-DOUBLE-EVICT -> t_epoch_reserve_two_exhausters (i) V exec 0, 1000/1000 V; 2 EXHAUST-BLOCKING-CLAIM -> (ii) V exec 0, 1000/1000 V ((i) 0/1000); 4F RESERVE-PER-THREAD-ONLY (both sites) -> t_epoch_reserve_floor S exec 0, 1000/1000 S; 7 SS11 -> map_recheck_sees_frame V exec 0, 1000/1000 V; 9 PANIC-NO-MARK-latch -> panic_guard_exclusive_latch V exec 0, 1000/1000 V; 24 LOAD-WAIT-STOP-NO-LOWER -> poison_wait_load V exec 0, 1000/1000 V; OWN-B (stale candidate kept latched) -> two_exhausters (i) V exec 0, 1000/1000 V twice; cross V exec 0, 1000/1000 V twice; floor survives 0/1000 (as stated: no stale candidate there); OWN-C (stale latch released only after the next is latched) -> two_exhausters (i) 1000/1000 V, cross 1000/1000 V; SWP1n (probe ignored, NIT-1 form) -> panic_guard_exclusive_latch D exec 0; correct build -> cross 1000/1000 ok as written and twice by census, two_exhausters (i) and (ii) 1000/1000 ok as written and by census
Followups: A-3c-C-E-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `a8d0659d01561b895ce3e2ed1dfc58ca371d9fae`. This is a narrow confirming gate over the rework of verdict REWORK `b03648658d3dd5d3ce58c6912f19506072d0a680` (on `b427f206`), whose only blocker was RW-1. That verdict's other findings stand and were not re-derived here, except for the spot checks below.

- **RW-1 is closed.** `cross()` reads `counts` (and now `highest`) in statements of their own after both joins (`0bc522bc`). On a fresh extract, row 3 fails at execution 0 with `Deadlock` in 0.1 s, and fails 1000/1000 `Deadlock` on both census runs. The watchdog never fired. The correct build passes 1000/1000 as written and on both census runs.
- **F2 is sound** (`c27dff6d`). `reserve_counter` and `HELD_RESERVE` move up to shared helpers. All four scenarios install the counter. Forms (i), (ii) and the cross variant assert `held_one` (exactly 1) after the joins and again through the checkpoint.
  - The previous gate's OWN-B fails 1000/1000 `Violation` on two census runs each in two_exhausters (i) and the cross variant ("highest count … was 2, not 1"). It survives the floor variant, as the commit and the docs say, because no stale candidate is met there.
  - This gate's own OWN-C, a narrower form that releases the stale latch only after the next one is taken, also fails 1000/1000 in both.
  - It cannot fail a correct build:
    - Every count is read after the joins.
    - `highest` is a max under a std mutex that the hook releases before it calls the pauser.
    - A reserve latch is held in every execution, by the pause's order, so a count of 0 cannot happen.
    - The correct build passes every exploration in the fresh gate and in this gate's census runs.
- **The NIT commit changes no assertion's meaning** (`a8d0659d`).
  - NIT-1 copies the `Option<fn>` out before the call. The guard is a temporary of that statement, and the order is unchanged: `std::thread::panicking()` is still read first. SWP1n (the probe ignored in its new form) is still caught.
  - NIT-3 turns four `assert_eq!(min_f(3), 46)` into `Err` returns with the same condition.
  - NIT-2, NIT-4 and NIT-5 change docs only.
- **No regression.** Rows 1, 2, 4F, 7, 9 and 24 were spot-checked, each on its own fresh extract. Each fails at execution 0 and 1000/1000 on census, in the class the previous verdict recorded.
- **The card's text changes are faithful** to NIT-4 (Work 7), NIT-5 (Work 8: "each read at that offset fails, while it is set"), NIT-7 (row 4 names both sites and the setup refusal) and NIT-8 (MAPPIN-KEPT fails at `wb_floor.rs:157`). Nothing else in the card changed (diff against `A-3c-C-E.card.pre-rw1.md`).

## 1. The gate run

- **The extract.** `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id was `17c8758cfdac2f1a09ddd67223b31af0ca370dec`. No `EXTRACT FAILED` line was printed, and `$fg` was removed afterwards.
- **The command.** It ran once, from `~/Workspace/neutron-v3`, on the full tip id.
  - It used `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, and the scope worked.
  - It used `CARGO_BUILD_JOBS=4` and `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-E`.
- **The output.** Stderr was empty. All 107 `test result:` lines are `ok`. No known load or zombie row failed, so nothing was re-run.

```
fresh-gate: commit a8d0659d01561b895ce3e2ed1dfc58ca371d9fae
fresh-gate: base 17c8758cfdac2f1a09ddd67223b31af0ca370dec
fresh-gate: checks passed (5161 files hashed in 1.69 s)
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

## 2. Scope, trial merge, Host smoke, Acceptance

- **Rework commits.** `0bc522bc` (RW-1), `c27dff6d` (F2) and `a8d0659d` (NIT-1 to NIT-5) touch `src/poison.rs` (test-hooks block and docs only), `tests/ck_reserve.rs`, `tests/ck_order.rs`, `tests/fs_harness.rs` and `tests/wb_support/file.rs`. Every one is in Touch only.
- **Trial merge.** `git merge-tree --write-tree nucleus/v3-scaffold card/v3-A-3c-C-E` is clean (tree `78d2ca7d9f64256f1037d9cfc749a8707f09550c`). The scaffold is still `17c8758c`, the base the fresh gate ran on.
- **Acceptance lines 6 and 7** were re-run on a fresh `--no-local` clone of the tip and printed `ok: no clock in the tests; the probe is test-hooks only` and `ok: scope`. Line 7 allows `nucleus/v3/verdicts/A-3c-C-E.md`.
- **Host smoke.** The card has no Host smoke section, so nothing was run. The rework adds no `systemd-run`, bus socket or `$XDG_RUNTIME_DIR` use.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** Lines 2–5 still grep exact positive counts (3, 2, 8, 2), and the rework adds or removes no test. No line is weak.
- **Code rules.** No `unsafe` and no new non-test `unwrap`, `expect` or `panic`. NIT-3 removes four in-execution panics. The production branch of `thread_panicking` is unchanged.

## 3. Mutation table (this gate, fresh extracts of a8d0659d)

| Row | Test | As written | Census |
|---|---|---|---|
| 3 CLAIM-LATCHES-MAP | `t_epoch_reserve_cross` | D, exec 0, 0.1 s | 1000/1000 D (51.2 s); 1000/1000 D (48.2 s) |
| correct build | `t_epoch_reserve_cross` | ok, 1000 executions (61.0 s) | 0/1000 (61.1 s); 0/1000 (399.8 s, host load ≈12 during the fresh gate) |
| correct build | `t_epoch_reserve_two_exhausters` | (i) ok, (ii) ok | (i) 0/1000; (ii) 0/1000 |
| OWN-B | `two_exhausters` (i) | V, exec 0: "highest count … was 2, not 1" | 1000/1000 V; 1000/1000 V |
| OWN-B | `t_epoch_reserve_cross` | V, exec 0: the same | 1000/1000 V; 1000/1000 V |
| OWN-B | `t_epoch_reserve_floor` | passes | 0/1000 (no stale candidate in that scenario) |
| OWN-C (gate's own) | `two_exhausters` (i) | V, exec 0 | 1000/1000 V |
| OWN-C (gate's own) | `t_epoch_reserve_cross` | V, exec 0 | 1000/1000 V |
| 1 EXHAUST-DOUBLE-EVICT | `two_exhausters` (i) | V, exec 0: K8's `Internal` | 1000/1000 V |
| 2 EXHAUST-BLOCKING-CLAIM | `two_exhausters` (ii) | V, exec 0: deciding `Seen(LatchQueued, Lpid(0), FrameId(41))` | (i) 0/1000, (ii) 1000/1000 V |
| 4F RESERVE-PER-THREAD-ONLY | `t_epoch_reserve_floor` | S, exec 0 | 1000/1000 S (499 s under load) |
| 7 SS11 | `map_recheck_sees_frame` | V, exec 0: deciding `MapRecheckLooked` | 1000/1000 V |
| 9 PANIC-NO-MARK-latch | `panic_guard_exclusive_latch` | V, exec 0: a second `LoadParked` | 1000/1000 V |
| 24 LOAD-WAIT-STOP-NO-LOWER | `poison_wait_load` | V, exec 0: L's old frame counts 1 pin | 1000/1000 V |
| SWP1n (gate's own sweep of NIT-1) | `panic_guard_exclusive_latch` | D, exec 0 | — |

- **OWN-C**, in `claim`'s K2–K5 loop: on the stale path the guard is kept in `prev`. It is dropped, with its `ReserveUnlatched`, only after the next candidate's `ReserveLatched` fires.
- **SWP1n**: `probe.is_some_and(|probe| probe())` becomes `false`.
- **Discipline.** Every mutant was reverted with its extract. The worktree's `git status` is clean.
- **The implementer's RESULT.** Its table agrees with every row this gate ran.

## Follow-up status

- **A-3c-B-F2.** All four items are delivered on this branch, as the previous verdict judged, and rows 9 and 24 were re-confirmed above. It **closes at this merge**.
- **A-3c-C-C-F3.** SS06, SS07 and SS11 are delivered here (SS11 re-confirmed above). SS17, SE01 and SG02, with the previous gate's SS07b, go to the hook card A-3c-C-G, which carries A-3c-C-E-F1. A-3c-C-C-F3 **closes at this merge**.
- **A-3c-C-E-F1** (stays **open**): the hook card, A-3c-C-G. It needs test-only pause points under `src/` for SS17, SE01, SG02 and SS07b. The description is unchanged from verdict `b0364865`: each order needs a `HookPoint` fired only under `test-hooks`, where a pause holds the thread between the two steps the edit swaps, plus a harness variant per order that fails in every execution.
- **A-3c-C-E-F2: closed on this branch** by `c27dff6d`. OWN-B and this gate's OWN-C fail every execution of two_exhausters (i) and the cross variant, and the correct build passes.

## NITs (no follow-up card, no re-gate of their own)

- NIT-A (`ck_reserve.rs`, form (ii)'s doc): F2's doc says the count would catch a double-held latch in (i) and the cross variant. Form (ii) asserts the same bound, but no stale candidate is met there, so OWN-B and OWN-C cannot reach 2 in it. The doc says this correctly ("B's failed try … takes no latch"). This NIT only notes that form (ii)'s check is a guard and is not exercised by a known mutant.
- NIT-B (host load): the correct build's second cross census took 399.8 s at a host load of about 12, while the fresh gate ran beside it. Alone it takes about 61 s, inside Limit 5. This is recorded as Limit 5 asks; no bound was changed.
