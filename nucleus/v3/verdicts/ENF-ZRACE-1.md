Card: ENF-ZRACE-1
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-ENF-ZRACE-1-gate-1 (T3 delegated task, Claude Code session 9c39f908-40e7-485f-b664-5a314b65e6c8, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit)
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 080eda2a2e5ee48c3c6eb2474c4add73a65f34ce
Mutants: G-NOOUT-ANYSIZE -> UNCAUGHT (whole suite 1108 ok, 0 FAIL; the base's row G catches it), Z-1 -> Z a zombie counts as dead, Z-2 -> same, Z-3 -> same, Z-4 -> K and Z rows, Z-5 -> Z a live one is killed first, HD-1 -> Z LIVE member, HD-2 -> Z zombie member, HD-3 -> Z LIVE member, O-1 -> Z undecodable comm and others, O-2 -> Z stopped, O-3 -> K BG CT ACC, O-4 -> K and its Z row, PG-3 -> Z missing pid file, ZR-FINALLY-NO-KILL -> K and its Z row, ZR-NO-WAIT -> K, its Z row, XCT, XAT, ZR-NEVER-HELD -> K and its Z row, ZR-CORPSE-NOT-KILLED -> the keeper's premise, ZR-NO-OUTPUT-IGNORED -> H XTR, ZR-ACCEPT-NO-OUTPUT -> XAQ, ZR-ACCEPT-STALL -> XAQ, ZR-CT-NO-CONTAINER -> never lands (XCN XCS XCT XCL), ZR-ACC-NO-CONTAINER -> never lands (XAN XAF XAT XAO XFS XFA), CT-NO-KILL-CHILD -> never lands (XCL), ZR-TMPDIR-KEPT -> XTM XTR, ZR-SILENT-SHAPE -> Z K row by chance (4 of 8), C-1 -> (e cost) git runs, C-2 -> (e cost) git runs, C-3 -> (e cost), G-NO-HANDLER -> K and its Z row, G-TERM-IGNORED -> K and its Z row, G-KILLPG-TERM -> BG, G-RES-KILLPG-ONLY -> Z a live one is killed first, G-WATCH-FOREVER -> K and its Z row, G-WATCH-LATE -> K and its Z row, G-NOOUT-NO-END -> XTR, G-NOOUT-FAKE-REASON -> H, G-NO-RESTART-LOOP -> H XTR, G-ACCEPT-TIMEOUT-SWALLOWED -> XAO, G-BURN-VERIFY-OBJECTS -> (j), G-BURN-VERIFY-REACHABLE -> (j), G-BURN-REF-VIOLATIONS -> RV cost
Followups: ENF-ZRACE-1-F1, ENF-ZRACE-1-F2

## Summary

The causes are right and the repaired rows hold under load. One raised limit
(D-4, `NO_OUTPUT_S` 1 s to 300 s) also took away the suite's only check that the
runner leaves alone an attempt that has printed. That is the harm this card had
to avoid, and one row closes it. Everything else is sound.

## Rework

**RW-1 (blocking): a runner that restarts a talking opencode is no longer seen.**
Mutant G-NOOUT-ANYSIZE, in `tools/run_card.py`, `main()`:
`if waited > NO_OUTPUT_S and st.st_size == 0:` becomes `if waited > NO_OUTPUT_S:`.
In production it kills and restarts every attempt that runs longer than ten
minutes, whatever it has printed.
- Base, row G alone: the mutant red 4 of 4, pristine green 4 of 4 (load 81 to
  105): the kill reads `no-output`, not `silence`. Row C asserts the same reason.
- Tip: C, G and H green; the whole suite 1108 ok, 0 FAIL.
- Cause: on the base every attempt met a 1 s limit. On the tip only H, XAQ, XTR
  and XRL set one, and none of their fakes has printed and still runs past it.

Wanted: one row in which the fake has printed, still runs, and meets the
no-output limit; the mutant fails it; it waits for a state, not a time. One such
row was tried in a copy (pristine green, mutant red, one run each): an action
that prints a line, waits until the attempt log
(`$E2E/cards/logs/$id.attempt1.jsonl`) has content, writes a file, sleeps 5 s and
ends; run as `"work <action>"` with `E2E_NO_OUTPUT_ON` on that file and
`E2E_STALL_S=300`; expected `rc == 0 and r['killed'] == []`. The form is the
implementer's choice. Add the mutant to the card's Mutation evidence. The card's
Limit 1 ("One row is added") changes with it.

## The gate

`fresh-gate.sh` and `git-env.sh` from a shallow clone of the scaffold
288067ce73ea3dcba5ab979482bed0fb61f240c7, base the same commit. All ten steps
EXIT=0, the enforcement suite included. Literal last line: `GATE EXIT=0`. This was
the second run. The first was ended from outside by this gate's own 30 minute
limit on a background command, in the enforcement step; it is no result, and
every step it had finished was 0.

## Points of the brief

1. **Causes.** C-1 reproduced (`reap.py`, 20 each): the waiting leader left a
   zombie 6 times, the leader that never waits 20, the leader killed first 20.
   C-4 reproduced: with the fake 4 s late the base prints the `.ocid` failure and
   the tip is green. C-5 seen: a cost row took 2.1 s by the clock for 44 ms of
   work. C-3 seen: pristine row C red once on the base at load about 100, two
   starts killed for no output. C-2, C-6 and C-7 judged by reading only. Each
   repair removes its cause, except C-3 in row XAQ (F1).
2. **Rows.** Names, base against tip: four gain "of processor time", one is new,
   none is gone (1107 and 1108 rows; two more differ only by a commit id). The
   processor-time rows see work in a child and in a grandchild, a failing command
   and a missing one; they do not see a pure wait of 3 s, as Limit 3 says. No
   changed row was found that passes without its subject having run. Raising
   `ATTEMPT_S` to 300 s blinds nothing: no row at the base is about it. The
   raised no-output limit does: RW-1.
3. **The `subprocess.run` patch.** The probe is the only call in `run_card.py`
   with a time limit, so it is the only user. No row at the base is about that
   limit, so none is blinded.
4. **Mutants.** All of the card's e2e and zombie mutants were run on the tip
   itself, and all are caught, ZR-SILENT-SHAPE by chance as the card says.
   SM-1, SM-2 and XOD were not run: they alter the marker, the listing check and
   the mask, none of which this diff touches; the rows about them share only the
   driver's limits. O-1-in, a control on the input, was not run.
5. **Repeats.** A block with H, K, BG, both zombie blocks, XCT, XCP, XAT, XAO, XAQ
   and XTR: 20 of 20 green, 55 rows each, load 34 to 80. The (j) and (e cost)
   rows: 20 of 20 green, 44 to 210 ms of processor time. RV cost was not repeated
   20 times: it was green in the gate and in both whole-suite runs of the tip.
6. **What remains.** The card's list is honest but misses XAQ (F1) and the rows
   in F2.
7. **Time and scope.** Whole suites side by side: tip 1031 s, base 1029 s, at
   load 36 to 65 on a shared host. One file changed, as Touch only allows.

Acceptance, on a fresh `--no-local` clone at the tip: line 1 exit 0
("test-enforcement: all passed"), line 2 exit 0, line 3 exit 0. Line 4 is the
gate; the fresh gate above stands for it, and it was not run a second time.

## Follow-ups

**ENF-ZRACE-1-F1: row XAQ still depends on the host's load.** Its no-output limit
is 5 s and covers the fake's own start and commit; the card itself has seen one
commit take over 30 s. With the fake 6 s late, and with each container 4 s late,
XAQ is red and nothing else in the block is. The limit should begin to count only
once the attempt is over, or be long enough with a line that outlasts it. It is
better than the base's 1 s, so it does not block. Best done in the rework; at the
latest before anyone reads a red XAQ as a defect of the runner.

**ENF-ZRACE-1-F2: limits outside the driver that a loaded host can pass.** By
reading, not seen red: `ct_rc unavailable`, and the mask block's call of
`containment_problem()`, use the runner's own 30 s probe, which the driver's patch
does not reach (D-11 saw that probe take longer); `ct_rc real-empty` looks 300
times for its members where its ACC twin looks 3000 times; three `acc_rc` rows
give a container 10 s; XAO gives its forge 20 s to start. To go with
TOOL-PROBE-LIMIT-1, or with TOOL-GATE-PAR-1-F1 to F4 if that opens the suite
first.
