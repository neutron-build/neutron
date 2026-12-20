Card: SQL-RELBUILD-2
Class: core
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: nv3-SQL-RELBUILD-2-gate-1 (Claude Code session a9f2ecab-6c57-4e74-abd2-d7380616b2ab, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit)
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: c0b8f806121e3e6daa3cb58f3715b46c5543a2ac
Mutants: STEP-DROPPED -> GS1 GS31, RED-IS-GREEN -> GS33-GS39, FIRST-LEVEL-READ -> GS37, NO-RUSTC-ACCEPTED -> GS38, CAP-LEAKS -> GS32, TIMEOUT-LONGER -> GS1 GS31, CLEAN-DROPPED -> GS40, O1-RC-IGNORED -> GS33-GS35, O5-RED-NOT-COUNTED -> GS33-GS40, O6-STDERR-DROPPED -> GS1 GS31, O2-CRATE-UNREAD -> UNCAUGHT, O3-CLEAN-WIDE -> UNCAUGHT, O4-ONE-LINE-READ -> UNCAUGHT, CAUSE-RESTORED -> relbuild step (real cargo), PROFILE-OVERRIDE -> relbuild step (real cargo)
Followups: none

## Summary
`gate.sh` gains one step, `relbuild`: nucleus-sql built in release at opt-level
3 under `ulimit -v 10485760` and `timeout 300`. With the real cargo it passes
the good tree and goes red, with the memory message, when SQL-RELBUILD-1's
attribute is removed. All five corrections of `verdicts/SQL-RELBUILD-1.md` are
in. No defect. Three of this gate's mutants survive the suite; the NITs say why
none needs a card.

## Gate run
- `fresh-gate.sh` came from a shallow `--no-local` clone of scaffold
  `df8390d8584c677bb4bc561fb50d3ae62f3d41db`, with CPUWeight 10000 and
  `CARGO_BUILD_JOBS=4`: `checks passed (5191 files hashed in 1.57 s)`, last
  line `GATE EXIT=0`, rc 0.
- **Which gate.sh ran: the card's.** The scaffold supplies only `fresh-gate.sh`,
  which runs `scripts/gate.sh` of its checkout of the commit. The output proves
  it: the scaffold's `gate.sh` has no `relbuild` step. It ran whole, with the
  real cargo, so no second run was needed.
- `relbuild: nucleus-sql built in release at opt-level 3 under ulimit -v 10485760`,
  `STEP relbuild EXIT=0`.
- `gate: enforcement-tests runs: the change touches the tooling: …`, the 11 rows
  GS31 to GS40 `ok`, `test-enforcement: all passed`, no `FAIL` line,
  `STEP enforcement-tests EXIT=0`. Every other step `EXIT=0`; 1311 tests
  passed, 0 failed, 1 ignored.
- **Scope: ok.** `gate.sh` and `test-enforcement.sh` only. Acceptance line 2
  passes, and `gate.sh` only gains lines. Lines 1 and 3 are the suite and the
  gate inside the run above; they were not run a second time.

## The step with the real cargo
Fresh extracts of the commit, the step lifted from each extract's `gate.sh`, at
most two builds at once, 34 GB available, every build under the cap and a
timeout.

| Tree or environment | Result |
|---|---|
| good, cold / warm / again after the rest | EXIT=0, 43 s / 6 s / 4 s (two lanes, not a cost measurement) |
| CAUSE-RESTORED (`#[inline(never)]` on `Expr::for_each` deleted) | EXIT=1, rc=101, `out of memory under the 10 GiB cap` |
| the same with `CARGO_INCREMENTAL=1` | EXIT=1, the same message |
| the same with 256 codegen units | EXIT=1, the same message |
| PROFILE-OVERRIDE (package opt-level 2) | EXIT=1, rc=0, `built at opt-level 2, not 3` |
| `RUSTFLAGS='-C opt-level=1'` | EXIT=1, `built at opt-level 1, not 3` |
| a real timeout (the 300 lowered to 2) | EXIT=1, rc=124, the timeout message; the build's rustc was gone |
| a lower hard limit (9437184) set first | EXIT=1, `cannot set the memory cap, so nothing was built` |
| `CARGO_TERM_QUIET=true`, `CARGO_TERM_COLOR=always` | EXIT=0 |
| `RUSTC_WRAPPER=/usr/bin/env` | EXIT=0, the wrapped line is read |
| `CARGO_TERM_PROGRESS_WHEN=always`, width 80 | **EXIT=1 on the good tree**, `rustc did not run` (NIT 1) |

The real timeout and the full gate with the real cargo, both unverified by the
author, are covered here.

## Review
- **Exit codes.** Under `set -uo pipefail` without `-e`, `rc=$?` follows the
  assignment alone and so is timeout's, which is cargo's or 124. `return` ends
  the subshell body with its status, which `step` counts.
- **The cap** is soft and hard, set before anything is built, and ends with the
  subshell (GS32). If it cannot be set nothing is built, and the step is red.
- **The level.** The last one on the line is read; `-O` after it is the same
  level in rustc 1.99.0 (`Equivalent to -C opt-level=3`). A level the pattern
  cannot read, or several levels, is red.
- **Skipping.** The step has no condition, and an empty answer, a `Fresh` crate
  or an unfinished build is red. The one way found by reading to pass unchecked
  is a compiler cache (Limits).
- **`cargo clean -p nucleus-sql --release`** removes that crate's release
  artifacts only (9 files, 8.6 MiB in the author's log). No later gate step
  uses them, and debug artifacts stay. A shared target directory loses one
  4-second rebuild.
- **Environments.** fresh-gate's container ran it. `promote-pass.sh` runs the
  same `gate.sh` in its pass worktree and reads only the last line; neither it
  nor fresh-gate sets a memory limit. CI (`.forgejo/workflows/nucleus-v3.yml`)
  sets color `always`, which the step overrides. CI itself was not run.
- **Readers of the output.** `merge-card.sh`, `audit-merges.sh`,
  `enforce-lib.sh` and `queue-check.sh` parse no `STEP` line. `run_card.py`
  matches `STEP \S+ EXIT=[1-9][0-9]*`, which accepts the new name.
- **The old rows.** The suite's diff removes two lines: the core-paths stub,
  which now also prints the cap, and `gs_skipped`'s list, which is stricter by
  one name. No row is changed or removed.
- **The card** is sound: its Work blocks are the committed text, its limits
  hold, and the mutants rerun here fail where its table says.

## Limits, none a defect here
- **A compiler cache.** A cached answer still prints `Running … opt-level=3`, so
  the step could pass without a compile, and a cache server started earlier
  compiles outside the cap. The card names the first half. No wrapper is
  configured on this host, in the repository or in CI. Whoever adopts one must
  clear it for this step.
- **A lock.** Another cargo holding the same target directory counts against the
  300 s. The result is red with the timeout message, never green.

NIT 1: with cargo's progress bar forced on, the bar shares a line with
`Running`, so a good tree is red with "rustc did not run". It fails closed, and
nothing here sets it. `CARGO_TERM_PROGRESS_WHEN=never` on the build would end it.

NIT 2: the suite does not see three edits. O2 reads any crate's rustc line and
O4 only the last level found; both matter only if the clean or the single
library target changes, and cargo prints one line for this crate today. O3
cleans the debug artifacts too, which costs a rebuild. The fake cargo could
print a dependency's line and check the clean's arguments.
