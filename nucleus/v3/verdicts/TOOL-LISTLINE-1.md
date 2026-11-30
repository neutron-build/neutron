Card: TOOL-LISTLINE-1
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent, T3 delegated task (TOOL-LISTLINE-1 P gate), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: bf8c238a25e267f563a64ae4ea12ef31147ce62a
Mutants: LL-OLD-RULE -> ZR-LIST+ZR-EXISTS+ZR-PIPE+ZR-FILE+ZR-BACKTICK+ZR-ORACLE+LL list+LL exists (8/8), LL-NO-RULE -> the 12 named rows (12/12), LL-EVIDENCE-DROPPED -> ZR-REPRINTED+ZR-ORACLE (2/2), LL-NOTE-KEEPS-RC -> LL filter still fails+LL note told (2/2), LL-UNCLOSED-TAKEN -> ZR-UNCLOSED (+ZT-UNCLOSED, ZR-ORACLE), gate's own G1 COMMENT-READ -> ZR-ORACLE, G2 OK-ONLY-EVIDENCE -> UNCAUGHT (TOOL-LISTLINE-1-F3), G3 STDERR-FILE-LOST -> ZT-STDERR-FILE-DUP+ZR-ORACLE
Followups: TOOL-LISTLINE-1-F1, TOOL-LISTLINE-1-F2, TOOL-LISTLINE-1-F3

## Summary
The change does what the card says and the fresh gate is green. It also
knowingly gives up part of what f3dec510 guarded, and this verdict accepts
that only with follow-ups.
- **The misfire is fixed.** On a `git archive` extract of scaffold 5dda0a2f,
  using the real cargo, each of C-2b's, C-2c's and C-2d's line 3 gives rc 0
  with 0 bytes. The old rule gives the note on each line. `no_tests_ran`
  gives None.
- **The purpose holds for direct lines.**
  - `cargo test -q -p nucleus-sql t_no_such_test_anywhere_zz` still gives
    the note, under both the old rule and the new one.
  - One real test (`--test priv_record t_priv_record`) passes under both.
- **The hole is partly reopened, for one class of line.** A line that hides
  cargo's stdout and checks weakly, or not at all, now passes a zero-test
  run that the old rule failed. Run through `no_tests_ran` with the output
  each line really produces, every shape below gets None where the old rule
  gave the note:
  - `cargo test … nomatch > /dev/null`
  - `… | tail -0`
  - `… >/tmp/f; true`
  - `x=$(cargo test …); echo ok`
  - `x=$(cargo test --no-run 2>&1)`
  - `… --no-run 2>&1 | grep -q Finished`
  - `… 2>&1 | grep -q 'test result: ok'`, which matches `ok. 0 passed`
  - `o=$(…) && … | grep -q ' 0 failed'`
  - `if cargo test … >/dev/null; then :; fi`
  - `! cargo test … >/dev/null || true`

  The card's own oracle lists `… no_such 2>&1 | grep -q "filtered out"` as
  HIDDEN and requires it to pass, so this is the design, not an accident.
  Only a direct `--no-run` still fails.

## Ruling on the focus questions
- **Taken-but-unchecked lines (J1).** I rule that the card's Acceptance
  review is the guard *for now*, and that this does not block the merge:
  - Acceptance lines are card text under `cards/`. A worker cannot write or
    edit them, so a no-op attempt needs a weak line written by the card
    author.
  - Before this change, every line that took stdout failed whatever the
    work, so no passing card can hold a weak line of this kind. I scanned
    all 243 `cargo test` Acceptance lines in `cards/`. Six become eligible
    for the exemption:
    - C-2b, C-2c and C-2d line 3, which check names or `ok\. 1 passed`;
    - A-4c0-T, which re-prints the output and checks `ok\. 8`;
    - X-5c-F4-F1-F1-F3-F2-F1-F2's two mutant lines, which re-print the
      output and check `rc=101` and the failure names.

    None of the six is weak.
  - "The line must inspect what it took" is no mechanical guard.
    `grep -q 'test result: ok'` inspects the output and still accepts
    0 passed. A check on the line's text cannot tell a sound check from a
    weak one.

  The real fix is to read the evidence, not the line's text (F1). Until
  then, card review carries a written rule (F2).
- **J1, file redirects.** Upheld. A file redirect hides output exactly as a
  pipe does. Striking it alone would buy no safety while the pipe stays, and
  `> f 2>&1; grep … f` is the X-5c shape, which does check.
- **J2–J5.** Sound, with one gap. J5(i) says a taken line that shows a
  `FAILED` summary at rc 0 still gets the note. That is true at this tip,
  but no row pins it (G2 is uncaught; F3).
- **The card as a card.** It is faithful to verdict C-2c's "Line 3, the
  runner's FAIL, is not a defect of the work" and to its remedy. It
  implements the "exempt the line" form. The Goal names the cost and the
  f3dec510 purpose correctly. The S/M/P tier discussion (J3) is right: a
  core path needs a P verdict.

## Gate run
- Scaffold `fresh-gate.sh` extracted from 5dda0a2f64c776653dd1aa1da0cf00a3a824a8e4
  through a `--no-local` shallow clone. No EXTRACT FAILED line. Run under
  `systemd-run --user --scope -p CPUWeight=10000`.
- `fresh-gate: commit bf8c238a25e267f563a64ae4ea12ef31147ce62a`
- `fresh-gate: base 5dda0a2f64c776653dd1aa1da0cf00a3a824a8e4`
- `fresh-gate: checks passed (5154 files hashed in 2.38 s)`
- `fresh-gate: 2 file(s) matched through their eol conversion`
- `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`,
  `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
- `gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/scripts/test-enforcement.sh nucleus/v3/tools/run_card.py`
- `STEP enforcement-tests EXIT=0`. No FAIL row. 35 ZR/ZT/LL rows ok
  (19 + 10 + 6). No known load row fired, so no re-run was needed.
- `STEP api-surface EXIT=0`
- Last line: `GATE EXIT=0`
- Trial merge with scaffold 5dda0a2f (`git merge-tree --write-tree`): clean,
  rc 0. The scaffold has not touched `tools/` or `scripts/` since the base
  9d937c43.
- **Scope.** Only the two Touch-only files changed: 434 lines added,
  3 removed, all 3 in run_card.py. Nothing in a protected path.
- **Host smoke.** The card has no `## Host smoke` section. Nothing in the
  diff calls `systemd-run` or reaches a bus socket.

## Scan against /bin/sh (dash)
- The 75-line oracle row passes inside the gate run.
- The gate ran its own fuzz: seed 7, 4000 generated lines (3602 with
  `cargo test`), run under `/bin/sh` with a stub cargo:
  - 1928 agree;
  - 30 pass-through: the scan reads taken, but the summary shows, so the
    evidence decides;
  - 1644 conservative: the scan reads direct, so the old rule applies;
  - 0 cases where the scan reads taken while a summary shows and that
    reading decides the outcome.
- By construction the scan cannot cause a visible summary to be ignored: a
  `test result: ` anywhere in the output is checked before the scan is
  consulted. A misread can only exempt a direct line that prints no summary,
  that is `--list`, `--no-run`, or a run with no test binary.

## Mutants
Each mutant was planted in its own fresh `git archive bf8c238a nucleus/v3
.forgejo | tar -x -m` extract with exact-match edits (each count checked;
2–5 changed lines against a pristine extract). The whole suite ran per lane,
5 lanes at once at CPUWeight=10000. The extracts were deleted afterwards.
- PRISTINE: ok=1005, FAIL=1. The one FAIL is
  `runner e2e: CT: premise: the SIGTERM forge's pgid and sid differ from the fake's`,
  the FAST-TRACK §3 load row; the gate's own run passed it.
- LL-OLD-RULE: caught, 8/8 named rows.
- LL-NO-RULE: caught, 12/12.
- LL-EVIDENCE-DROPPED: caught, 2/2. Its lane also failed the CT SIGTERM
  load rows.
- LL-NOTE-KEEPS-RC: caught, 2/2.
- LL-UNCLOSED-TAKEN: caught (ZR-UNCLOSED, ZT-UNCLOSED, ZR-ORACLE).
- G1 COMMENT-READ (the `#` word no longer ends the scan): caught, by
  ZR-ORACLE only. ZT-COMMENT does not separate it, because the comment's
  `cargo test > f` reads as taken either way.
- G2 OK-ONLY-EVIDENCE (`"test result: "` becomes `"test result: ok"` in the
  exemption's guard): **UNCAUGHT**, 1006 ok, 0 FAIL. On
  `cargo test … > f 2>&1; echo rc=$? >> f; tail -n 40 f; grep -qx rc=101 f`
  with a `test result: FAILED. 0 passed; 1 failed` output at rc 0:
  - the tip gives the note, as J5(i) says;
  - G2 gives None.

  The card's claim is true but unpinned (F3).
- G3 STDERR-FILE-LOST (`2> file` not tracked): caught (ZT-STDERR-FILE-DUP,
  ZR-ORACLE).

## Code review
- **`no_tests_ran`.** The order is rc, then text, then evidence, then the
  exemption, then the old expression verbatim. The note's text is byte for
  byte the old one. It is the only use of `NO_TESTS_NOTE`.
- **`cargo_stdout_taken`.**
  - Single quotes are handled before backslashes. Backticks cannot occur in
    a real line, because parse_card's `[^`]+` excludes them.
  - The `cargo test` text is matched before quote handling, which is the
    disclosed "every occurrence counts".
  - A stray `)` with an empty stack is skipped, and does no harm.
  - `>&-` reads as OTHER, so the line is direct and fails closed.
- **The main loop.** Three lines, the same `rc, out` contract as before.
  `failure_text` gets the note as before.
- **NIT:** the asymmetry on `--no-run`: direct fails, but captured or piped
  passes. It is harmless and covered by F1.
- **NIT:** J8's runtime-assembled `cargo test` in Acceptance line 5 is
  clever, but it hides the line from the very rule it tests.
  Acceptable for a tooling card.

## Follow-ups
- **TOOL-LISTLINE-1-F1: read the evidence, not the line's text.**
  - Replace the text-based exemption with evidence capture. For example, the
    runner puts a `cargo` shim first on the Acceptance line's PATH inside
    the container. For `cargo test` the shim copies every
    `^test result: ` line, and a marker for `-- --list`, to a side file the
    runner reads. The rule then sums `ok. N passed` over the side file
    whatever the line does with stdout.
  - Only an invocation that is entirely `-- --list` stays exempt.
  - This closes the shapes above (`> /dev/null`, `| grep -q 'test result: ok'`,
    `x=$(…); echo ok`, captured `--no-run`). It also removes the scan and
    its disclosed limits.
  - It must keep the C-2b/C-2c/C-2d lines and the X-5c mutant lines passing
    or failing as today, and the shim must not escape containment.
- **TOOL-LISTLINE-1-F2: an interim card-review rule.**
  - Until F1 lands, the card-writing rules and GATE-PROMPT's card review
    must require this: an Acceptance line whose `cargo test` stdout is
    captured, piped or redirected must itself check for a positive count
    (`ok\. [1-9]`, `N passed` with the exact N, or test names).
  - A bare `test result: ok`, `filtered out`, `0 failed`, `Finished` or an
    unchecked capture is a card defect.
  - This is a doc-only card for the orchestrator.
- **TOOL-LISTLINE-1-F3: pin J5(i).**
  - Add a ZR row: a taken line with rc 0 whose output shows
    `test result: FAILED. 0 passed; 1 failed` and no `ok` summary must get
    the note.
  - Or rule explicitly that such a line should stand, and then pin that.
  - Either way, mutant G2 (`"test result: ok" not in out`) must be caught.
