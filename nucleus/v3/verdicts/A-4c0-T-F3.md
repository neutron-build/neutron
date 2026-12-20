Card: A-4c0-T-F3
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5 (medium)
Gate-session: T3 task nv3-A-4c0-T-F3-gate-1 (a delegated review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3); independent P gate, risk tier R; it wrote neither the card nor the commit
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: ad98e592052bb048805b7b732ec7f494c101fd1a
Mutants: each on its own fresh `git archive ad98e592 nucleus/v2 nucleus/v3 | tar -x -m` extract, exact count-asserted replacement, judged by the card's Acceptance lines as written | 1 PIN-FLOATED-ENGINE, 2 PIN-FLOATED-SCHEDULERS, 3 PIN-FLOATED-STD -> each line 4 (rc 1); line 5 passes, as the card says | 4 PIN-REMOVED -> lines 4 and 5; line 3 passes at 81,400 | 5 PIN-OLD-PAIR -> lines 3 (NotExhausted at the 100,000 cap), 4 and 5 | 6 SAMPLED-AGAIN -> line 3; line 2 passes | 7 OWN-3 -> t_timed_wait_harness_lock_order, Deadlock at execution 410, 4 of 4 runs of the test; the binary whole 16 passed, 1 failed | 8 TIMED-EARLY-MODEL -> Violation at 0 | 9 TIMED-EARLY-AT-ONCE -> Deadlock at 0 | 10 TIMED-NEVER-NO-FIRE -> Deadlock at 0 | 11 TIMED-NEVER-UNTIMED -> Deadlock at 0 | 12 STEP-WAKES-LATER-DEADLINE -> Deadlock at 3240 | 13 WAIT-END-FLIPPED -> Violation at 0 | 14 T6-ZERO-INVERTED -> passes at 81,400, as the card requires | 15 CONTROL -> lines 2 to 6 pass | own G-PIN-MIXED (std =0.1.5 under engine =0.1.10) -> lines 4 and 5 | own G-CAP-EXACT (EXHAUSTIVE_CAP 81,400, the search's own size) -> line 3, NotExhausted | own G-SLEEP-HOLDS-M (the waiter keeps `m` while asleep) -> t_timed_wait_harness_lock_order, Deadlock at 202 | own G-OWN3-TIMEDOUT-ONLY (OWN-3 on the timed-out ending alone) -> t_timed_wait_harness_lock_order, Deadlock at 410 | own G-OWN3-WOKEN-ONLY (OWN-3 on the notified ending alone) -> UNCAUGHT by the whole binary, older than this card and outside it (NIT-3)
Followups: none

## Verdict in brief

**MERGE** on `ad98e592052bb048805b7b732ec7f494c101fd1a`. The three pins make the four shuttle crates' versions exact without a lock file, at the versions the scaffold resolves today. `t_timed_wait_harness_lock_order` now explores its whole fixture, 81,400 executions, and OWN-3 fails it in every run, at execution 410. No defect. Three NITs.

**Record (the orchestrator's ruling on the card's Q-8).** Harness numbers from before pass 232 (seeds' schedules, failing indices, shares and execution counts in earlier verdicts, cards and comments) belong to **shuttle-engine 0.1.8 with shuttle-std 0.1.5**. From this card on they belong to shuttle 0.9.10 with shuttle-engine 0.1.10, shuttle-schedulers 0.1.1 and shuttle-std 0.1.7. The earlier verdicts stay as they are. For passes 232 to 237 the evidence for the new pair is the registry's dates (both `.crate` files arrived 2026-12-18 14:31), not their logs, which do not name the engine.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, through the shallow `--no-local` clone. Printed scaffold id `d0daf25bb213ce5b4cc2db2a948ffd273d26c570`; no `EXTRACT FAILED`.
- Under the `CPUWeight=10000` scope, `CARGO_BUILD_JOBS=4`, with no other cargo job of this gate beside it.
- `fresh-gate: commit ad98e592052bb048805b7b732ec7f494c101fd1a`; `fresh-gate: base d0daf25bb213ce5b4cc2db2a948ffd273d26c570`; `fresh-gate: checks passed (5190 files hashed in 1.58 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 112 `test result:` lines: 1311 passed, 0 failed, 1 ignored.
- **Acceptance line 1 is covered by this run.** The implementer did not run it. The test step ran nucleus-store whole: its 47 test binaries stand in the log with the counts of the author's own crate run, in the same order, 500 passed and 0 failed, with the crate's doctest run (0 tests) apart. `timed_wait` is there with 17 passed in 10.30 s.
- Literal last line: `GATE EXIT=0`. Script exit 0. Stderr holds one line, `sh: 0: getcwd() failed: No such file or directory`, as in verdict A-4a-F-F1.

## Acceptance

Lines 2 to 9 verbatim on a fresh `--no-local` clone of the card branch with a local ref `nucleus/v3-scaffold` at `d0daf25b`: each rc 0. Line 2: 17 passed in 12.48 s. Line 3: `81400 executions (cap 100000)`, 11.12 s. Line 10 is the gate run. Lines 2 and 3 check a positive passed count.

## Scope and correctness

- Four files, +36/-16, one commit. The changed lines are exactly the card's five pairs (compared with `card/final.diff`). Nothing under `src/`, no lock file, three `=` lines under `[dev-dependencies]`. `git merge-tree` onto the scaffold is clean.
- **The pins are exact with no lock file.** In extracts with no `Cargo.lock`: with the pins, the new lock holds one entry each of shuttle 0.9.10, engine 0.1.10, schedulers 0.1.1 and std 0.1.7 (144 packages). With the pins removed it holds the same four, so this is what the scaffold resolves today. With the old pair pinned, 0.1.8 and 0.1.5 are taken although newer ones are in the registry, so it is the pin that decides and not the newest version. The requirements (`^0.1.8`, `^0.1.1`, `^0.1.5`; std 0.1.7 needs engine `^0.1.10`) were read in the crates' manifests; all of them are within 0.1, where cargo keeps one version of a crate. The pins hold these four only (TOOL-LOCKFILE-1 has the rest).
- **Only `lock_order` changes form.** The searches repeated with this gate's own probes, on the pins:

| fixture | cap 100,000 | cap 400,001 |
|---|---|---|
| `lock_order` | ends at 81,400 | ends at 81,400 |
| `steps` | not exhausted | not exhausted |
| `ties` | not exhausted | not exhausted |
| `rewait` | not exhausted | ends at 113,825 |
| `notify_then_step` | not exhausted | not exhausted |
| `notify_timed(true)` | not exhausted | not exhausted |
| `load_waiter(true)`, the parked order | not exhausted | not run |

- **The corrected comments are true.** On the pins: 70,723, 53,768, 6,956, 113,825 and 81,400. On the old pair, run again: 120,493, 132,520 and 7,780; `rewait` not exhausted at 400,001; `lock_order` not exhausted at the cap (with a larger cap it ends at 292,334). The 467,558 in `overflow`'s doc is of a form that is no longer in the tree; it was not re-measured, and that it is the old engine's rests on its date (2026-11-26, before 0.1.10 was on this host).
- **D-4's table.** The four harness binaries with `--nocapture --test-threads=1`: every line that prints an execution count equals the author's log, but for the changed test's own line.
- **No test is weaker.** `lock_order`'s body, the step limit, the cap, the presets and the seeds are unchanged. 2,000 sampled executions became every schedule of the fixture, with the same property judged, and a search that reaches the cap is a failure (G-CAP-EXACT). No test was added, removed, renamed or ignored.

## Findings

DEFECT: none.

- NIT-1 (the card, Work 0 (d) and (e)): the second command lists with `-e dev`, which hides the crates `shuttle` itself requires. On the unpinned manifest it prints `shuttle v0.9.10` alone, so the rule as written always stops the card. `-e dev,normal` lists all four. It changes nothing in the commit: this gate ran the right form.
- NIT-2 (`Cargo.toml:47`): the comment gives S-STORE §15 as the source of "a model test's result is a function of its bounds, its code and the model checker". S-STORE has no such sentence. It is `tests/harness/mod.rs:20-21`'s. The statement itself is true. The next card that edits these lines corrects the source.
- NIT-3 (older than this card; a suggestion for A-4c0-T-F2, which works on T6's order): the order "release the clock's mutex, then take `m`" is judged for a waiter that a step timed out, not for one that a notify woke. With OWN-3 on the notified ending alone, all 17 tests pass. Today both endings share one tail, so a plain OWN-3 is caught; only a build that splits them would slip through.

## A-7a

**A-7a can launch as it stands once this merges.** Nothing this card changes is in its Touch, its interface rows or its Acceptance: `tests/harness/mod.rs`, `tests/ck_reserve.rs`, `tests/wb_unit.rs` and `tests/wb_support/` are the same as at its Base 67f2bd95, as is everything under `src/`; S-STORE and R-1-memory have the hashes it names; its departure pattern still finds the same 13 lines.

Corrections worth making to its text, none of which blocks:
1. **Limit 10's figure.** "About 50-70 s per 1,000 executions per form" is not what this host gives: `ck_reserve` alone took 140.18 s with `--test-threads=1`, four runs of 1,000, so about 35 s each, and 75.09 s with the default threads. State those, or say that the implementer measures the Base first. Judged against the old figure, a run twice as slow would still pass.
2. **`tests/ck_map.rs`** moved when A-4a-G-F1 merged (pass 233), not by this card: its references there are 7 lines lower (`taken_rules_case` 448 -> 455, the comment `:2273` -> `:2280`), the file has 32 tests and not 31 (RESULT item 8), and the Split section still calls A-4a-G-F1 unmerged. The text of `taken_rules_case` that it rewrites is unchanged.

## Not verified

The 36 other sampled tests against the cap (HARNESS-CAP-SURVEY-1); NOTIFY-ONE's and LOAD-NO-NOTIFY's shares; `tests/latch.rs:1471` and `tests/buf_latch.rs:1421-1422`, about forms that are no test; an online resolution.

Evidence: `~/.cache/nv3-review/gate-A-4c0-T-F3/` (`fresh-gate.out`, `results.txt`, `logs/`, `tools/`).
