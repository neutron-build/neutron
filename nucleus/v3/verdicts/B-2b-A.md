Card: B-2b-A
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: b6e616438e4a3b4588d1ea40a212eb5cdf72132c
Mutants: WAIT-NO-GEN-RECHECK -> t_wait_gen_recheck + 1, WAIT-NO-ENDED-RECHECK -> t_cancel_wakes_waiter + 3, WAKE-KEEPS-EDGE -> t_wake_removes_edges, DEADLOCK-NO-SEARCH -> t_cancel_wakes_waiter + 7, DEADLOCK-EDGES-KEPT -> t_deadlock_one_victim + 1, DEADLOCK-SEARCH-RESET -> t_park_timed_c_a_waiter_that_others_wake_still_searches, LOCK-TIMEOUT-RESET -> t_park_timed_a_keeps_its_deadline, CANCEL-NO-WAKE -> t_cancel_wakes_waiter, SEARCH-AGAIN -> t_cancel_wakes_waiter + 6, CANCEL-SIGNALS-UNLOCKED -> t_cancel_wakes_waiter, CANCEL-LAST-WINS -> t_cancel_wakes_waiter, CANCEL-NOT-IN-PARK -> t_cancel_wakes_waiter, EDGE-KEPT-ON-RETURN -> t_cancel_wakes_waiter + 4, POISON-LOST-WAKEUP -> t_wait_poison + 1, POISON-WAITER-PARKED -> t_wait_poison + 2, BROADCAST-UNLOCKED -> t_wait_poison, BROADCAST-BY-LIST -> t_wait_poison_by_a_panic_under_the_graph, BROADCAST-SKIPS-POISONED -> t_wait_poison_by_a_panic_under_the_place, NO-MARK-ON-PANIC -> t_wait_poison_by_a_panic_under_the_graph + 1, NO-BROADCAST-ON-PANIC -> t_wait_poison_by_a_panic_under_the_graph + 1, PLACE-WAKES-ONE -> t_cancel_wakes_waiter, PLACE-WAKES-ONE-RELEASE -> t_cancel_wakes_waiter, PARK-UNTIMED -> t_park_timed_a_keeps_its_deadline + 3, WOKEN-NOT-CLEARED -> t_park_timed_a_keeps_its_deadline + 1, WOKEN-CLEARED-LATE -> t_cancel_wakes_waiter + 4, WAKE-BEFORE-CHANGE -> t_wait_gen_recheck + 1, SLOT-NOT-RETURNED -> what_a_session_is_refused, DROP-LEAVES-LIVE -> what_a_session_is_refused, SEARCH-STOPS-EARLY -> the_graph_is_a_set_of_edges, UNLINK-FORGETS-BEHIND -> t_cancel_wakes_waiter; the gate's own: OWN-FLAG-SHARED -> t_cancel_wakes_waiter, OWN-RELEASE-WAKES-ONE-OF-WORD -> UNCAUGHT (F1), OWN-UNBLOCK-ONE -> the_graph_is_a_set_of_edges, OWN-END-WAKES-FIRST -> t_cancel_wakes_waiter + 6, OWN-STANDS-ANY -> UNCAUGHT (F1), OWN-FIRST-EDGE-ONLY -> UNCAUGHT (F1), OWN-LAST-EDGE-ONLY -> t_park_timed_c_a_waiter_that_others_wake_still_searches, OWN-RECHECK-OUTSIDE -> t_cancel_wakes_waiter + 3, OWN-SLOT-BEFORE-END -> UNCAUGHT (F1), OWN-STOP-NO-BROADCAST -> UNCAUGHT (F2), OWN-BROKEN-NO-MARK -> UNCAUGHT (F2), OWN-BROADCAST-BEFORE-RELEASE -> t_wait_poison_by_a_panic_under_the_place, OWN-BROADCAST-BEFORE-MARK -> UNCAUGHT (F2), OWN-MARK-AFTER-RELEASE -> UNCAUGHT (F2), OWN-CANCEL-FLAG-AFTER-SIGNAL -> t_cancel_wakes_waiter, OWN-LATER-DEADLINE -> t_park_timed_a_keeps_its_deadline + 1, OWN-TIMEOUT-BEFORE-CANCEL -> UNCAUGHT (F2), OWN-CYCLE-BEFORE-POISON -> UNCAUGHT (F2)
Followups: B-2b-A-F1, B-2b-A-F2

## Verdict in brief

I found no defect in the code: no lost wake-up, no cycle with two victims or none, no edge left behind. What is missing is tests: four faults that would lose a wake-up or leave a false edge pass the whole suite (F1), and six smaller ones do too (F2).

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit b6e616438e4a3b4588d1ea40a212eb5cdf72132c`, `fresh-gate: base e40bdc77261f776e01dfc674c9362b084e828865`, `fresh-gate: checks passed (5531 files hashed in 2.46 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 178 of 178 ok in 2112 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, enforcement-tests, api-surface-selftest, api-surface: `EXIT=0`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## Scope

One merge base, a clean tree, seven changed files, all on the Touch-only list. In nucleus-store only a doc comment changed.

## 1. A wake-up against going to sleep

- **Grant, new edge.** The waker changes the word and then takes the graph's mutex. The waiter reads the word and puts its edges in under one hold of that mutex. So either it sees the change, or the waker finds the edge. The woken flag is cleared before the edges go in, so a wake after them is kept. A late wake from an earlier wait only makes the acquire try again.
- **Cancel, poison.** The flag or mark is set first, then the place's mutex is taken and all its sleepers are signalled. The waiter tests both under that mutex and lets go of it only by sleeping.
- **Timeout, search.** Every return from the sleep reads the clock again. Both times count from the acquire's first wait.
- **The two mutexes** are never held together. `stop` and the broadcast run with neither held.

## 2. Victims and edges

- A cycle is closed by an insert, and the member that made it searches after that insert, so somebody finds it. The victim takes its edges out under the same hold as its search, so nobody finds it twice.
- Every return after the insert goes through `remove`, that of a failed sleep too. If the graph's mutex is poisoned the edges stay, and nobody reads them, as C-T0 6.3 says.
- **A slot's next transaction** inherits nothing: `end` stores the ended bit before it takes out the edges, an old `Blocker` no longer stands after that, and the slot goes back last.
- **A panic** under either mutex: mark, release, broadcast. NIT: in `Held::sleep` the three parts are locals and would drop in the reverse order, broadcast first, if the wait itself panicked. The standard library's wait has no such panic here.

## 3. The smaller models and the ordering

- `Fewer` leaves out the switches just before an atomic read. Every such read that decides a sleep is made under the mutex that the writer takes after its write. A write that falls just before the read is therefore the same as one before the lock, which the model has. By reasoning, I see no fault that could hide there.
- The same argument needs no order from the atomics themselves, so SeqCst on the flags is not relied on. The store's atomics are SeqCst.
- Three of the every-schedule forms were run again on this commit and end green with the card's counts: `t_wait_gen_recheck` 238,214, `t_park_timed` (a) 95,914 and (b) 1,076,530. The two longer ones were not repeated.

## 4. Mutants

All 30 of the author's were run on this commit, each test by itself with a limit of 60 s, on a green base. All are caught, and **the five "runs without an end" all fail by name** once the harness stops at the first failing schedule, as the suite does. The author's runner hit its limit because it counts every failing schedule. In the real suite two of them also leave tests that never end, on real threads or in a loop of their own: WAIT-NO-ENDED-RECHECK in `what_a_session_is_refused`, and UNLINK-FORGETS-BEHIND in `the_graph_is_a_set_of_edges`. SEARCH-AGAIN and UNLINK-FORGETS-BEHIND also take one harness test each past the 60 s.

Of the gate's own 18, eight are caught by the suite. Eight of the other ten fail in six tests that the gate wrote, which are green on the commit; one of these, OWN-BROADCAST-BEFORE-MARK, the suite also caught in one of its two runs. OWN-MARK-AFTER-RELEASE and OWN-CYCLE-BEFORE-POISON are caught by nothing.

One of the gate's tests hung on the green build at first, since it waited on `MemEnv`, whose clock stands still. It was rewritten on the model clock, and the mutants it judges were run again.

## Follow-ups

**B-2b-A-F1** (FIX-NOW: B-2b-B changes these functions and B-1b waits on several holders; put the tests in before the queue's code). The code is right, but no test in the suite fails when:
- one of several blockers has changed and the waiter still goes to sleep (OWN-STANDS-ANY);
- only the first blocker gets an edge (OWN-FIRST-EDGE-ONLY);
- a release wakes one waiter of several (OWN-RELEASE-WAKES-ONE-OF-WORD);
- a session gives its slot back before it ends its transaction, so the next one there inherits edges (OWN-SLOT-BEFORE-END).

Three short harness tests catch all four: a wait for two owners of which one ends, in both orders; two waiters on one owner that ends, with one, two and three places; and a new session in the slot of one that is being dropped.

**B-2b-A-F2** (PRE-RELEASE). Not held by a test: that a broken graph marks the store and wakes the others (OWN-STOP-NO-BROADCAST, OWN-BROKEN-NO-MARK); that a cancel goes before 55P03 (OWN-TIMEOUT-BEFORE-CANCEL); and, but by luck, that a panic makes its mark before it broadcasts (OWN-BROADCAST-BEFORE-MARK). For the last, a test's own `Waiters` in the free `Joiner::Wal` place can look at the mark when it is woken. OWN-MARK-AFTER-RELEASE and OWN-CYCLE-BEFORE-POISON need a race that only a hook could steer; reading is enough for them.

NIT: `what_a_session_is_refused` waits with `NEVER` on real threads, so a lost return hangs the suite. A time limit, as in `panics`, would give it a name.

NIT: BROADCAST-UNLOCKED fails in few schedules (the card saw 3 of 1,000). The seed is fixed, so it stays caught until the code's steps change.

## Not run

UNMEASURED: the every-schedule forms of `t_wake_removes_edges` and `t_deadlock_one_victim`; the cost of a wait, a release or a search; any machine that is not x86.
