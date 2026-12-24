Card: TOOL-GATE-PAR-1
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-TOOL-GATE-PAR-1-gate-1 (Claude Code session a15d225c-155a-4b52-bd4b-e9fb631a1321, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit)
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 95ae39398e819d7b4486f3401b34eb6758c5faa4
Mutants: P-1 -> RT3 RT5 RT10 RT17 RT23, P-2 -> RT4, P-4 -> RT7, P-5 -> RT8, P-7 -> RT11 RT12, P-8 -> RT12, P-9 -> RT13, P-12 -> RT23, P-20 -> RT3-RT10 RT15-RT17 RT23, P-22 -> RT22, P-23 -> RT11-RT14 RT24, G-1 -> GS3 GS42, G-2 -> GS1-GS3 GS41-GS43 and others, G-3 -> GS3 GS42, G-4 -> GS3 GS42, G-5 -> GS1-GS3 GS41-GS43 GS45 and others, G-6 -> GS45, O-1 HEAVY-NEVER-FREED -> the suite hangs, O-2 NO-NOTIFY -> the suite hangs, O-3 POP-WRONG -> RT22, O-4 LOST-JOB -> RT1-RT4 RT10 RT19 RT23, O-11 NO-RESULT-OK -> RT6, O-12 IGNORED-UNCOUNTED -> RT1 RT3 RT8 and others, O-16 TEST-STATUS-LOST -> GS41, O-17 LIST-FAILURE-SKIPPED -> RT15, O-19 TEST-ARG-LOST -> RT1 RT2, O-5 NO-SWEEP -> UNCAUGHT, O-15 TOTAL-UNCHECKED -> UNCAUGHT, O-6 NO-LIMIT -> UNCAUGHT, O-7 ONE-NAME-TWICE -> UNCAUGHT, O-8 RUNS-TWICE -> UNCAUGHT, O-9 RECORD-RC -> UNCAUGHT, O-10 CAT-STATUS -> UNCAUGHT, O-13 DOC-OK-UNCHECKED -> UNCAUGHT, O-14 STDERR-DROPPED -> UNCAUGHT, O-18 WASM-DROPPED -> UNCAUGHT, O-20 HELD-LEFT -> UNCAUGHT, O-21 METADATA-RC -> UNCAUGHT
Followups: TOOL-GATE-PAR-1-F1, TOOL-GATE-PAR-1-F2, TOOL-GATE-PAR-1-F3, TOOL-GATE-PAR-1-F4

## Summary

No way was found to a green that `cargo test --workspace` would call red, nor to a green
for a test that never ran. Every divergence found is the other way: red where cargo is
green. One of these (F1, ordinary doc tests beside a `compile_fail` one) will stop a
normal card, and no worker may edit the runner, so F1 should land before the first card
that writes doc tests.

## Gate run

The scaffold's own fresh-gate.sh, extracted by GATE-PROMPT step 1 from scaffold
9c7dcbe12fa0514c57955a5e553552f348ec2ddf, `NV3_GATE_FULL=1`, `CARGO_BUILD_JOBS=4`,
NV3_TEST_SLOTS unset, in the `gate` slot with CPUWeight=10000, 27 min 38 s, shared host:

    fresh-gate: commit 95ae39398e819d7b4486f3401b34eb6758c5faa4
    fresh-gate: base 9c7dcbe12fa0514c57955a5e553552f348ec2ddf
    fresh-gate: checks passed (5264 files hashed in 3.21 s)
    fresh-gate: 2 file(s) matched through their eol conversion
    run-tests: 114 test binaries with 1442 tests, and the doc tests of 11 crates, 4 at once
    run-tests: 115 of 115 ok in 1034 s

All ten STEP lines are EXIT=0, `test-enforcement: all passed`, 24 RT rows and 8 GS41-GS45
rows ok. Literal last line: `GATE EXIT=0`, exit status 0.

## Findings by the brief's points

**1. A wrong green.** 57 small real workspaces, each run by `cargo test -q --workspace`
and by the runner (cargo 1.99.0); one of them (`dyn-dep`) did not build in either and
shows nothing. Everything red under cargo was red under the runner: failing test, abort,
an imitated result line followed by a failure, a harness = false target that exits 3, a
failing test in a bin, in an example or bench with `test = true`, a feature switched on by
another member, RUSTFLAGS, a broken example, a compile error, a failing doc test. The
runner is red, and cargo green, for a test that calls `exit(0)` early and for a cargo
runner (config or environment) that runs `true` in place of the tests.
With the real gate.sh and run_tests.py over a fake cargo: a binary killed by itself,
stopped or looping (limit lowered to 4 s), a binary that kills the runner, a `--list` that
is short, long, not UTF-8 or killed, a plan directory used twice, a disk full before the
plan, stdout on /dev/full, clippy failing last, clippy's shell killed, a worker thread
that dies: all red. Two gates at once: both green, nothing shared. A binary may pass while
the disk is full if its own result line was still written; its exit status was 0. A test
that imitates the whole result line AND exits 0 passes, as it did under cargo.

**2. The same tests.** On the real tree, `cargo test --workspace -- --list` against the
plan's binaries, each with cargo's recorded environment and directory: the same 114
executables by file name and hash, and for each the same set of names; 1442 and 1442. The
11 doc-test crates hold 0 doc tests. The fresh gate has 125 `test result: ok` lines, 1441
passed and 1 ignored.

**3. What a card under gate can newly reach.** A binary's stdout is a file in the run's
directory, so `/proc/self/fd/1` leads there. Tried: overwriting plan.json changes nothing
(it is already in memory); overwriting `beside` changes the log, not the status (a red
clippy stays GATE EXIT=1); writing a green text into another binary's output does not hide
its non-zero exit, but does turn an exit-0 binary without a result green; deleting the
directory is red. All need intent. Before this card cargo took any exit 0 as green, and
the same user in the same container could already rewrite test binaries, gate.sh or cargo's
cache, and signal every process. No new power over a status cargo would have reported.

**4. Readers.** Read: fresh-gate.sh passes the status through, promote-pass.sh reads the
last line, merge-card.sh and audit-merges.sh read the verdict, the CI file the exit
status. Run: run_card.py's gate_passed and failure_text on five logs, right each time;
`STEP test EXIT=1` in place of 101 is listed. The CI file's CARGO_TERM_COLOR=always is
green in a small workspace. If clippy's shell is killed or mktemp fails, the gate is red
with no red STEP line (F4).

**5. Visibility.** Failures, panics and warnings are all in the log; warnings appear twice
(two cargo calls). The failures are named again at the end, so a red run is easier to read
than before. A binary's output appears only when it ends (F3).

**6. Rows and mutants.** 17 of the card's 29 re-run: all caught, by the rows the
implementer's table gives. 21 of my own: 9 caught, 12 UNCAUGHT. O-5 and O-15 guard the
same thing twice (each alone is equivalent; I made a worker die by hand and the step was
red). O-8, O-9 and O-21 have a second check behind them. The rest are F2.

**7. Mechanics.** Three files changed, all in Touch only. run_tests.py is the card's text
but for one comment figure (ruling I4); the patch is the card's, additions only in the
suite. Acceptance 2, 3 and 4 exit 0. Line 1 was not run as its own command: the same
suite passed inside the fresh gate with 24 and 8 rows. No conflict with the scaffold. For
promote-pass.sh: it hands NV3_TEST_SLOTS on to gate.sh; its gate call and last-line test,
copied into a dry run without git, gave "8 at once" and the right answer for a green and
a red gate, and the gate and runner rows pass with NV3_TEST_SLOTS=8 set.

UNMEASURED: the real tree at 8 at once (the drafter's runs did it), a real promote, CI
itself, two real gates side by side by me.

NIT: under a C locale Python adds LC_CTYPE=C.UTF-8 to the environment the tests get; cargo
does not.
NIT: CARGO_BUILD_JOBS=default and negative values are valid for cargo and refused here.
NIT: "2 doc-test results, not 1 that say ok" does not say what is wrong.

## Follow-ups

**TOOL-GATE-PAR-1-F1: legal workspaces that cargo passes and the runner refuses.**
(a) An edition 2024 crate with an ordinary doc test and a `compile_fail` or
`standalone_crate` one: rustdoc prints two result lines for the crate, doc_check wants
one. Do this first. (b) `doctest = false`: `cargo test --doc` runs those doc tests all the
same. (c) `test = false` on a lib or bin: `--lib --bins` selects it, the build does not;
probably `--tests` alone is enough (UNMEASURED). (d) Two crates in directories of one name
whose targets share kind and name. (e) A thread or child that still prints after libtest's
result line, or into it: red by chance. Add a row for each that is fixed. The count of doc
results must stay a check that a crate cannot vanish.

**TOOL-GATE-PAR-1-F2: guards no row holds.** Removing any of these leaves the suite green:
the 3,600 s limit (O-6); the refusal of two binaries of one name (O-7), without which one
of the two would vanish from a green run; the `ok` in the doc results (O-13); stderr in
the output (O-14); the status of `cat "$held/beside"` (O-10); the two new wasm crates
(O-18); the removal of the held directory (O-20). Each wants a row, O-7 and O-6 first.

**TOOL-GATE-PAR-1-F3: output is unbounded and late.** A binary's output lies in TMPDIR (a
tmpfs on this host, so memory) and is then read whole: 400 MB of short lines took the
runner to 3.3 GB. A test that prints in a loop for up to an hour could fill /tmp and the
memory for every lane. Cap the size (over it: kill, red, print head and tail). And a
binary that hangs is not named anywhere until its limit; if the gate is ended from outside
first (the 2-hour limit, CI's 90 minutes), the log does not say which ones were running
and their partial output is lost. Print a line when a binary starts.

**TOOL-GATE-PAR-1-F4: gate.sh when it is cut short.** (a) If `mktemp -d` fails, the
comment "there is no plan" is wrong: `--plan ""` means the current directory, so the tests
run and `jobs/` and `plan.json` (with the whole environment) stay in nucleus/v3, and
clippy, fmt, deny and wasm32 have no STEP line. The gate is red, but a promote's worktree
is then dirty. Stop with a named failure instead. (b) SIGTERM or SIGHUP to gate.sh outside
fresh-gate's container leaves the runner, its binaries and the steps beside it running,
and the held directory in place; a trap should end them. (c) Print a STEP line, or a
named failure, for each step beside the tests that never reported.
