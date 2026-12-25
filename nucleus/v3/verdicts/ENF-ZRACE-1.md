Card: ENF-ZRACE-1
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-ENF-ZRACE-1-gate-2 (T3 delegated task, Claude Code session 56c330b2-e317-4a22-b943-4dfa79d6b1d2, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit under judgement)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 3a0da6c4aec2511335510e6718f0a8a415e680dc
Mutants: ACCEPT-TIMEOUT-WAITS -> UNCAUGHT (the base's never lands XAO catches it), FINALLY-WAITS -> UNCAUGHT (the base's never lands XCT catches it), ACCEPT-STALL-EARLY -> UNCAUGHT (the base's XAQ catches it), KILL-LATE-7 -> UNCAUGHT (the base's never lands XCS XCL catch it), NOOUT-ANYSIZE -> XTK, XTK-HALF -> XTK, CLOCK-NOT-RESET-FOR-ATTEMPT-2 -> A, SILENCE-WAITS -> XFS (init wait and exit 143), KILL-SKIP-CONTAINED -> seven kill_child unit rows, KILL-LATE-12 -> five kill_child unit rows, PROBE-HANGS -> E run 1, MISS-END -> E run 1
Followups: ENF-ZRACE-1-F2, ENF-ZRACE-1-F3

## Summary

RW-1 and F1 are closed, the changed rows are steady under load, and the gate is
green. But the forges' new clock (D-8) starts at the runner's kill, so a runner
that waits for the process to end instead of killing it is no longer seen on two
paths. In production that runner never ends. The base sees both. Two rows close it.

## Rework

**RW-2 (blocking): a runner that waits instead of killing is no longer seen.**
On the base the forge lands 8 s after its own start, so it lands while such a
runner waits. On the tip its 8 s begin at `os.killpg`, which comes only after
opencode, or the line, has ended by itself; by then the forge is dead with its
namespace, and "never lands" is green. Two mutants of `tools/run_card.py`:
- ACCEPT-TIMEOUT-WAITS: `finish_contained` catches `TimeoutExpired`, does
  `proc.wait()` and raises again. A hanging Acceptance line holds the runner for
  good. Base: never lands (XAO) red 2 of 2, "the forge landed", pristine 2 of 2
  green (load 21 to 25). Tip: the same rows green 2 of 2, and the whole CT and ACC
  block 92 ok, 0 FAIL.
- FINALLY-WAITS: `main()`'s `finally` does `child.wait()` before
  `end_container(child)`. A runner that gets SIGTERM waits for opencode. Base:
  never lands (XCT) red with "the forge landed" in the 2 runs in which its fixed
  timer let the row reach the state. Tip: XCT and XAO green 2 of 2; K, its Z row
  and the rest of that block 36 ok, 0 FAIL, only 870 s long; the CT and ACC block
  has one red, XHB, by the 1 s silence limit under load (O-1), not by the mutant.

The whole suite was not run with these two. It is not needed for the claim: an
Acceptance timeout expires only in two unit rows of `acc_rc` and in XAO, and a
SIGTERM reaches the runner in mid-run only in K, its Z row, XCT, XAT, XFS and XFA.
All of these are in the blocks named above.

Wanted: XCT and XAO each show that the runner's kill met a live container. A form
tried in a copy: the driver's `marked()` writes `live` when `os.killpg` returned
and `gone` when it raised, and one row after each of the two runs wants `live` in
the last line. Pristine green 2 of 2, each mutant red on its own row, one run each
(load 20 to 23). It waits for no time. The form is the implementer's choice. XCS
and XCL are worth the same row: SILENCE-WAITS is seen today only because XFS
happens to miss its init wait. Add the mutants to the card's Mutation evidence,
and to its table the entry "the forges' 8 s: a kill that comes only after the
process's own end".

## The gate

`fresh-gate.sh` and `git-env.sh` from a shallow clone of the scaffold; scaffold
and base c9083254da67f7e534f9905a87cc4b89b7e225ec. Every step EXIT=0, the
enforcement suite included ("test-enforcement: all passed"). Literal last line:
`GATE EXIT=0`. The scaffold has since moved to
f86dfc0ddad05f0aadc8e3c142731773ee3b1314; `scripts/` and `tools/` are the same in
both, and the gate was not repeated.

## Points of the brief

1. **RW-1: closed.** NOOUT-ANYSIZE red on XTK 4 of 4, a narrower one (XTK-HALF:
   restart below 1000 bytes) red too; the block of 22 rows with XTK, the clock
   row, XAQ and XTR green 11 of 11 unmutated, load 24 to 57. The row waits for
   states: the line in the attempt log, then the runner's question. Its one time,
   20 s, runs out only if the runner never asks, and H and XTR see that runner.
2. **The table.** Every limit, wait and patch of ea63d142..3a0da6c4 is in it. It
   lacks the defect of RW-2, F3's, and a kill that is merely late (below). Both
   entries judged by reading are right in their result: PROBE-HANGS is red (base
   44 s, tip 344 s); MISS-END is red after about 20 s, not 300, by the silence
   limit. The four defects without a row are accepted: two are what load looks
   like, one was not caught on the base either, and a pure wait of a git reader is
   Limit 3.
3. **The hooks.** The kill mark, the clock notes, the limits at the scope check and
   the probe patch do not change what the runner does. A runner that never reaches
   the scope check hook fails XAQ by its premise. One that never reaches the kill
   hook is RW-2. The sleep trap misses `python3 -I` and `/usr/bin/sleep` by its
   path; the four helpers use neither.
4. **The forges from the kill.** A runner that never kills in `kill_child`
   (KILL-SKIP-CONTAINED): on the base six never lands rows were red, on the tip
   none, but seven unit rows of `kill_child` see it on both. A kill 12 s late: unit
   rows. A kill 7 s late: seen on the base (XCS, XCL), not on the tip; accepted,
   since a loaded host looks the same and the commit still falls inside the
   runner's range. A kill that comes only after the process's own end: RW-2. The
   wrong group was not run: the mark is written in a `finally`, so by reading the
   forge lands in the wait as on the base.
5. **Names.** 1107 rows on the base, 1110 on the tip: three new, four gained "of
   processor time", none lost. Acceptance's greps fit the names.
6. **O-1 and F2.** Not made worse. The default `STALL_S` is 1 s as on the base.
7. **Scope and Acceptance.** One file and this verdict changed. On a fresh
   `--no-local` clone lines 2 and 3 exit 0. Line 1 was started three times and cut
   each time (a restart, then a starved host), so it has no result of its own; its
   three counts, taken on the gate's output of the same suite at the same commit,
   are 7, 4 and 1, with 0 FAIL. Line 4 is the gate above.

D-5 seen at work: a burn of 2.3 s that took 170 s by the clock was measured as
2,307 ms.

## Merge pass 272 (run 1, 12 red rows)

Not all twelve were ended by the silence limit. By the log:

| Rows | Cause there | On this tip |
|---|---|---|
| XCT: premise, exits 143, never lands (3) | SIGTERM before the runner had its handler: no result, no branch | green: it waits for `.forgeid` |
| XCP: survives into Acceptance (1) | the forge landed inside its own run | green: it waits for the end of the run |
| XAQ (1) | no output within 1 s, restart | green: 300 s until the attempt is over |
| XCN (1), XAN (2), XAT (2), XOM (2) | killed for 1 s of silence after the fake's last line | **red again**: that limit is unchanged (O-1) |

So five of the twelve would have been green and seven not, and the pass red all the
same. This is judged from the log and the code, not by a rerun of that hour. This
gate saw the same silence red on the tip, in XHB and XTM. Merging this card alone
will not make the passes green; O-1 (30 s by default, 1 s in the rows that want the
kill) has to land with it or straight after it. That is the orchestrator's choice.

## Remarks

- NIT: a shortened block that ends with XHB can exit 1 with every row green: the
  heartbeat fake still writes when the trap removes the folder. The trap is the
  base's, and in the whole suite many rows follow.

## Follow-ups

**ENF-ZRACE-1-F1: closed.** XAQ no longer depends on the fake's start.

**ENF-ZRACE-1-F2: open**, as described in the first verdict (a2df1acc).

**ENF-ZRACE-1-F3: a limit of the attempt that the runner reads before the attempt
and applies to an Acceptance line is not seen.** Mutant ACCEPT-STALL-EARLY:
`min(ACCEPT_S, STALL_S)` taken at the start of `main()`. Base XAQ red, tip green
(one run each, in the block that holds XAQ), because D-13 lowers the limits only
at the scope check. It can only end a line too early, which fails the card, so it
guards the runner's timing and does not block. XAQ could give the limits a value
that is long for the fake and still shorter than the line, or the driver could
note the limit the runner passes to the line.
