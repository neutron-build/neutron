Card: ENF-ZRACE-1
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-ENF-ZRACE-1-gate-3 (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit under judgement)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: ed823db39495dba3f3d917da58d39daa767e1d0e
Mutants: NOOUT-ANYSIZE -> XTK, XTK-HALF -> XTK, RELAY-AT-EOF -> C + G + XTK + XSC, SILENCE-FROM-START -> XSC, ACCEPT-STALL-EARLY -> XAQ, SILENCE-WAITS -> XCS live + XCL live + XFS, FINALLY-WAITS -> XCT live, ACCEPT-TIMEOUT-WAITS -> XAO live, OWN-ACCEPT-TERM-WAITS -> XAT live + XFA, OWN-NOOUT-WAITS -> XTR live, OWN-SILENCE-JOIN-FIRST -> XFS alone (XCS and XCL live are green), OWN-FINALLY-WAITS-NOREAP -> UNCAUGHT (the base's never lands XCT catches it), CLOCK-NOT-RESET-FOR-ATTEMPT-2 -> UNCAUGHT (on a quiet base too)
Followups: ENF-ZRACE-1-F2, ENF-ZRACE-1-F4

## Summary
RW-2 as written, O-1 and F3 are closed. The gate is green and the repaired rows hold under load. One gap of RW-2's kind is left, narrower: a runner that waits for the process's own end without reaping it still counts as having met a live container. The runner of today does not do that. F4 closes it in the driver; the change is tried below.

## The gate
fresh-gate.sh and git-env.sh from a shallow clone of the scaffold, on the laptop, in the `gate` slot, once. Scaffold and base e020529a3a528438e15b527bd79a5ac1110a4bc8. Every step EXIT=0, enforcement-tests included ("test-enforcement: all passed", 0 FAIL). Last line `GATE EXIT=0`.

## RW-2
Each mutant of the second verdict is red on its own new row, and so are two of my own on the other two paths (a SIGTERM during an Acceptance line; the restart for no output). The unmutated CT and ACC block is 98 of 98.

**What is left (F4).** `marked()` writes `live` when `os.killpg` returned. It also returns for a leader that is dead and not yet reaped. `child.wait()`, `poll()` and `communicate()` reap, a wait on a pidfd, a `waitid` with WNOWAIT, or a `pump.join()` do not. On the tip:
- OWN-FINALLY-WAITS-NOREAP (`main()`'s `finally` waits with `os.waitid(..., WNOWAIT)` and then ends the container): the CT and ACC block is 98 of 98 and the K and Z block 36 of 36, only 300 s longer for each such run. On the base, never lands (XCT) is red. The whole suite was not run with it.
- OWN-SILENCE-JOIN-FIRST (`pump.join()` before `end_container` at the silence kill, one swapped line): XCS and XCL live are green after 300 s each. Only XFS is red, as it was for SILENCE-WAITS before this rework. On the base XCS, XCL and XFS never lands are red.

So for this one kind of defect rows XCT, XCS and XCL see less than before the card.

**Why this does not block.** It takes a future change of the runner that waits in one of these forms, and `tools/run_card.py` changes only through a P gate. Every reaping wait is now seen, and by a state instead of a race. Left unmerged, the base's rows keep turning passes red. If the second gate's rule is applied to the letter (REWORK if the tip can pass a runner that never ends), this is a REWORK; that is the orchestrator's choice, and F4 is small enough to go first.

## O-1
The driver's silence limit is 30 s, and 1 s up to the first kill in C, G, H, XCS, XCL, XFS, XR2 and XR4: all rows whose fake goes silent and that want that kill. LATE-END-4 (not a defect: the fake lives 4 s past its last line, as on a starved host): base 22 rows red in the CT and ACC block, tip none there and none in the block with A, C, G, H, XAQ and XTR. What the 1 s showed by accident, a silence counted from the start, is XSC's now.

## F3
Closed: XAQ asks for the time given to the line, and ACCEPT-STALL-EARLY is red on it.

## Under load
Eight busy loops at nice 5, 290 s, beside the other mutant runs, load 18 to 21: the K, BG and Z block 36 of 36, the CT and ACC block 98 of 98, one run each.

## No row lost
By name against the base: ten rows new, four renamed "of processor time", none gone. CLOCK-NOT-RESET-FOR-ATTEMPT-2 was red in the second gate only because an attempt there took minutes; on a quiet host neither base nor tip sees it, so nothing is lost by the card.

## Acceptance
Line 2 exits 0. Line 3: only its two files differ from the base. Line 4 is the gate above. **Line 1 cannot pass as the card stands:** it wants 7 rows, and XSC, whose name begins with `H: `, makes 8 in the gate's output of the same suite. Its other counts are 4 and 1, as asked, with 0 FAIL. The card needs `-eq 8`; the script is right. The card's table and mutation list also lack this rework.

## Follow-ups
**ENF-ZRACE-1-F4 (FIX-NOW): a dead, unreaped leader counts as live.** Tried in a copy: `marked()` reads the state in `/proc/<pid>/stat` before the kill and writes `gone` for `Z` or a missing entry. Unmutated 98 of 98; OWN-FINALLY-WAITS-NOREAP red on XCT live; OWN-SILENCE-JOIN-FIRST red on XCS and XCL live. One run each.

**ENF-ZRACE-1-F2 (PRE-RELEASE): open**, as in the first verdict (a2df1acc): limits outside the driver that a loaded host can pass. Not touched by this rework, not seen red here.
