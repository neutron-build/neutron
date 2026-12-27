Card: B-2b-B
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-27
Gate-exit: GATE EXIT=0
Commit: 6a6c9851ca6544425c16d5cf1bf4e6f05020a76d
Mutants: LEAVE-NO-SIGNAL -> t_queue_rule_edges, GRANT-BEFORE-POISON -> t_queue_poison, OWN-MODES-NOT-RECORDED -> t_queue_marks, RELEASE-NO-SECOND-LOOK -> UNCAUGHT (F3), JOIN-NO-SECOND-LOOK -> UNCAUGHT (F3), LEAVE-WALKS-ON-TIMEOUT-ONLY -> UNCAUGHT (F3), MINE-ONCE -> UNCAUGHT (F3), PLACE-KEPT -> UNCAUGHT (F3), OBJECT-STAYS-IN-SLAB -> UNCAUGHT (F3), ROOM-FOR-ONE -> UNCAUGHT (F4), WAIT-PAIR-OUT -> UNCAUGHT (F4), CANCEL-BEFORE-SEARCH -> UNCAUGHT (F4), BOTH-MARKS-LAST -> UNCAUGHT (F4)
Followups: B-2b-B-F1, B-2b-B-F2, B-2b-B-F3, B-2b-B-F4

## Verdict in brief

The queue, the walk, the search and the return do what the card and C-T0 6.3 say. I found no lost wake-up, no wrong grant and no wrong 40P01 in them. Two traps wait for the first real caller (F1, F2); nobody calls the code yet, so they do not stop the merge, but B-2a must not start on them. The suite is thinner than its mutant table suggests: ten of the gate's thirteen mutants pass it (F3, F4).

All mutants above are the gate's own. The author's 29 are in the author's report and were not repeated.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit 6a6c9851ca6544425c16d5cf1bf4e6f05020a76d`, `fresh-gate: base 4583ccc239db9af1807b48b91c04e4ee3506b2d1`, `fresh-gate: checks passed (5567 files hashed in 3.06 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 187 of 187 ok in 455 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

The run was started by the orchestrator; I read its output.

## Scope

Ten commits on one merge base, a clean tree, six files, all under crates/nucleus-txn/src. No `unsafe`; no unwrap, expect or panic outside tests.

## 1. The order of the return, and the search

- **The return.** Flag cleared under the place's mutex, place let go, then table, graph and look in one section. In the look: poison, grant, search, cancel, `lock_timeout`, as the card has it. A signal sent after the clearing is kept for the next park; a grant made before the look is seen by the look.
- **Every leave walks**, in one place in the code for all three reasons, and its signals follow outside the mutexes. A poisoned wait leaves its request where it is, as nobody reads it any more.
- **One search.** It enters a queue from a stored edge and leaves it by one, with one number. The searcher's own locks are tested for each reached request, outside the marks. What the holder marks pass over is only the expanding node's own lock, and that node has been seen.
- **A cycle is whole when its last member begins to wait:** a new request placed before others gives edges only to and from itself, and a grant takes no edge from a cycle, since the granted one runs.

## 2. Mutexes, room and panics

- Table, then graph, everywhere; no place's mutex, `stop` or broadcast under either. `Both` drops mark, graph, table, broadcast. The pair of guards around the walk and its signals stands in `release` and in the wait.
- The holders have room for every request after each join and each hold, so the walk allocates nothing. Its only error is `Broken`.
- **F1:** `Waits::both` asserts that the thread is not panicking. See below.

## 3. What nobody searches (judgment calls 3 and 4)

The race of `R1`'s look with the release is whole, and it is the one that matters. Leaving `R2` out of it loses little: `R2` then sleeps against a signal in the same way as `R1`. In the late signal's two searches the state handed from one to the other is one flag, so the cut is sound. Its sampled form reaches the case in 79 of 1,000.

Three races are searched by no test, sampled or not:
- **a leaver's walk and signal against a sleeper behind it.** In `t_queue_rule_edges` (b) and (c) the one behind begins its wait only after the leaver is done;
- **the two stages of `join` against a release:** every test joins before anything races, or races only the poison;
- **the two stages of `release` against the object going home,** because the last request has left.

I wrote all three. On the commit every schedule of each ends green, on `Fewer`: 1,581,862 in 55 s, 31,208 in 1 s, and 20,724 in 1 s. Two of the second looks have a mutant that the suite lets pass (F3).

## 4. QUEUE-LEAVE-NO-WAKE (judgment call 16)

The author is right that the grant race cannot fail there. `t_queue_rule_edges` (b) and (c) hold the walk for a timeout alone. With LEAVE-WALKS-ON-TIMEOUT-ONLY, a leave by 40P01 or by cancel grants nobody, and the suite is green. In case (a) the victim's own release walks the queue a moment later and hides it. The code is one path for all three, so it is right today. F3.

## 5. The proptest's reference

It is independent. It writes out every edge from the holders and the queue and from its own set of stored edges, and searches that; it shares with the code only the table of conflicts and the records. The walk's reference is "grant the first that can go, again and again". Its rounds are still too poor for one rule: MINE-ONCE tests the searcher's own locks only for the first request that is reached, and passes all 8,000 rounds and `t_queue_marks`. A graph of four sessions shows the cycle it loses.

## 6. The older tests

None is weaker. Every test function of the base is still there, and what changed in them is visibility and a time limit. The gate's six tests for B-2b-A kept their meaning, and two more catch the two mutants that had none.

## 7. The surface for B-2a

As small as the card says, and enough: PostgreSQL's place, the early 40P01 and "hold" can all be written with `queue`, `mode`, `own`, `conflicts` and `held_by_others`. Two notes for B-2a: a session's end does not let go of its locks here, so they must go before its slot does; and see F2.

## Follow-ups

**B-2b-B-F1** (FIX-NOW, before B-2a). `release` on an object with a queue, called while the thread unwinds from a panic, aborts the process in a build with debug assertions: the `debug_assert!` in `Waits::both` fails, and that is a second panic. An abort in a transaction's `Drop` is such a call, and decision D-6 of B-2b-A says that a session which goes in somebody else's panic must not stop the store. Seen on the commit. With debug assertions off, the same test passes: the lock goes and the waiter is granted. Drop the assertion, or let it accept a thread that was panicking already.

**B-2b-B-F2** (FIX-NOW, before B-2a). An acquire of a mode the transaction already holds adds a second record. The count for that mode is then 2, so the walk and the rule take one of the two for somebody else's: after RE, RE, a request for S queues behind its own transaction, and the search finds no cycle, so it would wait until a timeout or for ever. Seen on the commit. C-T0 6.1 says that a transaction re-taking a mode it holds is granted, and that it holds a key in a mode once. Let `join` answer "holds" with nothing changed in that case, or make it `Broken` and say so in the doc of `acquire`.

**B-2b-B-F3** (FIX-NOW, before B-2a builds on the queue). The code is right, but no test in the suite fails when a leave by 40P01 or by cancel does not walk (LEAVE-WALKS-ON-TIMEOUT-ONLY); when stage B of `release` or of `join` does not look again (RELEASE-NO-SECOND-LOOK: the lock is never let go; JOIN-NO-SECOND-LOOK); when the searcher's own locks are tested for one request only (MINE-ONCE: a missed deadlock); or when an object does not leave the slab or its place is not given back (OBJECT-STAYS-IN-SLAB, PLACE-KEPT: after a few objects the store stops). The gate's tests catch all six. For the join the sampled form does not reach the case in 1,000 schedules: put the every-schedule form into the suite, it takes a second.

**B-2b-B-F4** (PRE-RELEASE). Not held by a test either: the room for every request (ROOM-FOR-ONE); the guards around a leaver's walk and signals (WAIT-PAIR-OUT); 40P01 before the cancel when both are due (CANCEL-BEFORE-SEARCH); and the mark before `Both` lets go (BOTH-MARKS-LAST), for which `Released` of `tests.rs` can serve. The gate has tests for the first two. Also the docs of `acquire` and `join` promise the poison's and the cancel's error first, but a lock that is free is granted by stage A without a look at either: say so.

The gate's tests: `~/.cache/nv3-review/gate-B-2b-B/own_tests.rs`. The two named `own_doubt_*` fail until F1 and F2 are done.

## Not run

UNMEASURED: `t_wake_removes_edges_every_schedule` on this graph (the author's run was cut at 1,100 s); the author's searches and mutants a second time; any time of a search; a machine that is not x86.
