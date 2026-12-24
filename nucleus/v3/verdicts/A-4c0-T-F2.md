Card: A-4c0-T-F2
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6 (medium)
Gate-session: Claude session 6a75f86e-3a9f-4909-b7b6-384188ecf798 (a review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3; the same session gates A-4c); independent P gate, risk tier R; it wrote neither the card nor the commit
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: f8c3a8b9959123e2341974b8128f82c55cfd68ec
Mutants: in `ModelEnv::timed_wait` of `tests/harness/clock.rs`, on a `git archive f8c3a8b9` extract, count-asserted replacements, each judged by the whole binary (19 tests) | CONTROL -> 19 passed; zero_lock_order 4,666, woken_lock_order 81,400, lock_order 81,400 executions | T6-ZERO-INVERTED -> t_timed_wait_harness_zero_lock_order, Deadlock at execution 410; 18 passed, 1 failed | T6-ZERO-NODROP -> the same | OWN3-WOKEN-ONLY -> t_timed_wait_harness_woken_lock_order, Deadlock at 410; 18 and 1 | OWN3-TIMEDOUT-ONLY -> t_timed_wait_harness_lock_order, Deadlock at 410; 18 and 1 | OWN-3 -> lock_order and woken_lock_order, Deadlock at 410 each; 17 and 2 | ZERO-TRYLOCK -> zero_lock_order, at 290; 18 and 1 | ZERO-WOKEN -> zero and zero_lock_order, at 0; 17 and 2 | ZERO-REGISTER -> the same two, at 0; 17 and 2 | T6-ZERO-SWAP -> 19 passed, zero_lock_order at 4,858: an equivalent, shown below | own T-WOKEN-AS-TIMEDOUT (a notified waiter answers TimedOut) -> woken_lock_order and five older tests | own T-TAIL-TRYLOCK-WOKEN (a notified waiter takes `m` back by try_lock) -> woken_lock_order and three older tests | own T-ZERO-KEEPS-M (the zero wait never lets go of `m`) -> UNCAUGHT, zero_lock_order at 2,166 (NIT-1) | own T-HELD-INVERTED (OWN-3 for a waiter that slept in T9's hold alone) -> UNCAUGHT (NIT-2)
Followups: none

## Verdict in brief

**MERGE** on `f8c3a8b9959123e2341974b8128f82c55cfd68ec`. The two new tests judge T6's order at the two returns that no test judged: the zero wait's, and that of a wait which a notify ended. Both searches end below the cap, so each covers every schedule of its fixture. No defect. Two NITs.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, extracted at scaffold `caba5b8453a82cc3eb075ae6c18517274d4bf26b` (no `EXTRACT FAILED`), in the `CPUWeight=10000` scope, `CARGO_BUILD_JOBS=4`.
- `fresh-gate: commit f8c3a8b9959123e2341974b8128f82c55cfd68ec`; `fresh-gate: base b861262cd4e63591549b4ba2aeb9729cc7d20374`; `fresh-gate: checks passed (5216 files hashed in 7.40 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 115 `test result:` lines: 1395 passed, 0 failed, 1 ignored.
- Literal last line: `GATE EXIT=0`. Script exit 0. Stderr holds one line, `sh: 0: getcwd() failed: No such file or directory`.
- This is the second run. The first was killed inside its test step at 50 minutes, by the time limit of the shell this gate had started it from. It gave no result, and nothing had failed in it.

## Acceptance

Lines 2 to 5 verbatim on a fresh `--no-local` clone of the card branch: each rc 0. Line 2: 19 passed. Line 3: 4,666 executions. Line 4: 81,400. Line 5: `scope: ok`. Line 1 (the whole crate) was not run apart: the gate run's test step ran it. Line 6 is the gate run.

## Scope and correctness

- One file, `tests/timed_wait.rs`, +126/-1, one commit, equal to the card's prototype. Nothing under `src/`; no `unsafe`; no test removed, renamed, ignored or weakened. The scaffold moved to `36b96745` during this gate; `git merge-tree` onto it is clean.
- **The two orders are the ones the code has and needs.** `timed_wait` takes `m` back in two places only: the zero wait's return, and the tail that a timed-out and a notified wait share. Both release the clock's mutex first. A notify and a registration take the clock's mutex under `m` (T2, T4), so taking `m` under the clock's mutex closes a cycle.
- **`zero_lock_order` reaches that cycle:** `B` holds `m` and waits for the clock to register, while `A` waits for `m`. **`woken_lock_order` reaches it on the notified ending:** nothing steps the clock before `A` returned, and the scenario requires `A` to answer `Woken`. So the timed-out ending cannot stand in for it, and OWN3-WOKEN-ONLY and OWN3-TIMEDOUT-ONLY fail in different tests.
- **T6-ZERO-SWAP is an equivalent.** It exchanges two unconditional drops that cannot fail. Between them and the lock nothing is read or written, and `m` is retaken after both, so the thread never waits while it holds either. Only the interleavings differ (4,858 against 4,666). The exhaustive search passes over all of them, and each must give the scenario's one outcome.

## Findings

DEFECT: none.

- NIT-1 (T2, not T6): a zero wait that keeps `m` throughout passes all 19 tests. T2 says that it "releases and takes back `m`". The build is no less safe, but it explores less: another thread could never run in a wait of no time. A scenario in which `B` must get `m` during `A`'s zero wait in at least one schedule would judge it. For the next card that edits this file.
- NIT-2: a waiter that slept in T9's hold and then takes `m` back under the clock's mutex passes, if only that path is inverted. Today every ending shares one tail, and a plain OWN-3 is caught by two tests. Only a build that splits the tail could slip through.

## Not verified

Other seeds or caps of the older sampled tests; the time these tests cost on an idle host (it was shared: the binary took 20 to 430 s).

Evidence: `~/.cache/nv3-review/gate-A-4c/` (`fresh-A-4c0-T-F2.*`, `l4.out`, `logs/F.*`, `acc.out`, `gm.py`, `t2mut.py`).
