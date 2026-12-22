Card: C-2-SPEC-5
Class: spec
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2r-regate-1 (Claude Code session 95252f3e-4da0-41a7-998b-92d95a0c1275, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the edit)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: 90070fb47ba72648b5cfb4c910a51b5c0f125f7f
Mutants: n/a
Followups: none

## Summary

The edit is the card's, the sentence is true, no other place in docs/ contradicts it,
and 3 MiB is the right promise. It must merge before C-2r, in the same pass: until
C-2r is in, `parse::MIN_STACK` names nothing.

The fresh gate ran once, with the scaffold's script of 922bb98d: `fresh-gate: commit
90070fb4…`, `fresh-gate: base 922bb98d…`, every STEP EXIT=0 (enforcement-tests
skipped: no scripts/ or tools/ change), last line `GATE EXIT=0`. Its stderr holds one
line, `sh: 0: getcwd() failed`. Acceptance lines 1 to 3 pass.

## The points

**The edits.** S-1 to S-3 applied by script to the base's text, each anchor found
exactly once, give the tip's file byte for byte. No other file changes.

**The sentence.** Measured by this session with a probe of its own, cargo's release
build of C-2r's tip 989fc7d8, x86-64 Linux, parse, bind and drop on one thread,
bisected to 1 KiB. The statement is `SELECT 1 UNION SELECT 1 INTERSECT (` 46 times,
`SELECT 1`, ` COLLATE x` N times, ` ]`.

| Statement | Answer | Least stack |
|---|---|---|
| N = 9,900 | 42601 | 2,341 KiB (the doc: 2,342; the other two sessions' figure) |
| the same, cut off without the ` ]` | 42601 | 2,341 KiB |
| N = 9,900 on 2,048 KiB | overflow | |
| 46 brackets, no chain | 42601 | 1,756 KiB |
| 47 brackets, no chain | 54001, nesting | 1,792 KiB |
| the first with `CREATE TABLE x AS ` before it | 42601 | 2,357 KiB |

"Both within the limits above" holds: at 46 brackets the chain may have 9,908
operators, and 9,909 are the operator refusal; 47 brackets are the nesting refusal.
The figure is one statement's, given as the reason 2 MiB fails; the sentence does not
call it the worst, and it is not (2,358).

**The rest of docs/.**
- §1.3 "The stack", its last sentence: what the pin was measured to do "within those
  stacks" and within 2 MiB in a debug build. True of 2 MiB, so of 3.
- §1.3 "Walks" and §8 O-6 say "the stack above" and "§1.3's stack": they follow.
- §1.3's pair on a 512 KiB and a 2 MiB thread, §6's I-BIND-LIMITS row and
  SPINE-RECURSIVE give the threads of tests, not a caller's promise, and
  `t_bind_limits` still uses them. A test on less than the promise is the stricter one.
- No other file of docs/ speaks of the binder's or the parse step's stack. R-1 counts
  the stacks of the store's own threads as measured, and gives no figure for them.

**The ruling.** Against the worst found by the first gate of C-2r, which this session
measured again (2,357 and 8,443 KiB):

| Build | Promise | Worst found | Spare |
|---|---|---|---|
| release | 3,072 KiB | 2,358 KiB | 714 KiB, 23 % |
| debug | 16,384 KiB | 8,443 KiB | 7,941 KiB, 48 % |

- 2 MiB is false. 2.5 MiB would leave 8 %, too little over a figure that is a search
  and no proof. 4 MiB buys room nothing found needs, and D-5's wasm32 build pays for
  its stack in linear memory.
- A stricter limit on statements instead (S-4) would refuse some that run, to spare
  callers a setting they must make anyway: Rust's default thread has 2 MiB.
- Debug at 16 MiB is ample, and lowering it would gain nothing.
- What could move the figure is known: the pin, the repair of C-2l-F5 (the costliest
  nest is its shape) and wasm32's frames, which nobody has measured. O-6 has the
  limits measured again when the pin moves; C-2r's verdict says so of C-2l-F5.

NIT: the promise is stack **free**. C-5, C-7 and D-5 give a thread `MIN_STACK` and
their own frames above the call, not `MIN_STACK` in all; QUEUE's duty on C-5 reads as
if the constant were the thread's size. No caller exists yet, so nothing is wrong
today; C-5's card should say it.

NIT: "a debug build" is `cfg!(debug_assertions)` in the constant. A profile without
optimization and without debug assertions would get 3 MiB and need over 8. No profile
of the workspace does that.

## Not run
- The wasm32 stack, other targets than x86-64 Linux, and threads on Windows and macOS.
- A new search for a worse statement: the first gate of C-2r made it.
