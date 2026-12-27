Card: B-1b-A
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-27
Gate-exit: GATE EXIT=0
Commit: bf75b9a7df508b4743a520ac58175d2ebc717978
Mutants: 9 of the gate's own in code: 8 caught by the suite, UNDO-RESTORE-NO-WAKE not (F3); the author's 40-odd are taken from their logs, not run again
Followups: B-1b-A-F1, B-1b-A-F2, B-1b-A-F3

## Verdict in brief

I found no way for two live transactions to hold conflicting modes on one key, and no lost wake in the code. Two faults of memory, neither of them of locking: a tree's table can stay in the directory when two purges meet (F1, seen), and a key's list can keep room that nobody pays for (F2, seen). One wake has no test (F3). No interface has to change for B-1c-B.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit bf75b9a7df508b4743a520ac58175d2ebc717978`, `fresh-gate: base f75561ab34367f2681664443c8109eaee7fdd51e`, `fresh-gate: checks passed (5572 files hashed in 1.49 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 188 of 188 ok in 358 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## The gate's own runs

One sandbox job: the 26 tests of `row_locks` with `--include-ignored` (without `contention` and `share_*`), five of mine, nine mutants, and three builds for F1. All 26 pass on the commit.

| Build | Result |
|---|---|
| the commit, two real threads that end and purge one shared tree, 300,000 rounds | **2 trees stay in the directory** |
| the same, with yields between the release of the shard and the drop of the clone | 294,571 stay |
| the commit with `drop(clone)` before `drop(shard)`; and that with the yields | 0; 0 |
| the commit, 38 of 40 KEY SHARE holders ended, one replaced them, all 38 purged | 2 entries, **room for 64** (F2) |
| STRENGTHEN-UNSEEN (an own entry is granted any mode) | caught by 2 |
| REPLACE-DROPS-LIVE (a single live holder gives way) | caught by 4 |
| ROLLBACK-DROPS-EARLIER-RECORDS; ROLLBACK-WEAKENED-UNTOLD | caught by 2 each |
| MOST-IS-SEQ; USES-ONLY-CHANGED; NO-RECORD-FOR-A-WRITE; PURGE-STOPS-EARLY | caught by the proptest alone |
| UNDO-RESTORE-NO-WAKE (the undo of a strengthening does not wake) | **not caught** (F3) |

My own waiter test did not catch the last one, nor ROLLBACK-WEAKENED-UNTOLD: it does not make the waiter sleep first, so it says nothing.

## 1. Exclusion

- **The look and the grant** are one hold of the partition's mutex. After `More`, `busy` and a wait everything is looked at again.
- **"Covered" as numbers is right.** The modes' conflicts are nested (8, 12, 14, 15), and a sum of bits is at least the asked bit exactly if the strongest mode held is.
- **Committed but not ended** counts as live: the look reads only the ENDED bit, in the same word that `wait_for` checks.
- **Purge beside an acquire:** by the owner's pointer, and the entry holds the owner's `Arc`, so an address cannot come back.
- **A tree dropped and made again:** its table goes only if nobody has it in a list. The count can be too high (F1), never too low, so no two tables of one tree serve at once.
- **Undo:** any later acquire of the key keeps the lock, also if that use was undone or rolled back. That is only more lock. An old receipt could match a new entry only if a rollback had removed the entry in between; that needs `s` at or below the operation's own seq, which ends the operation.
- **`rollback_to`:** each first seq has a record that the rollback visits. What stays is weaker than or equal to what others were granted against.

## 2. Liveness

- Undo and rollback change the entry, let go, then bump. The end is `wait`'s own. A rollback that only weakens answers `true`.
- The list of blockers can miss a holder that came, or grew stronger, after the look. The waiter is then still blocked by those it lists, and it looks again when one of them ends. A cycle is found through these edges or after that look.
- All live conflicting holders go to `wait_for`, so a cycle through the second one is seen.
- The undo of a strengthening wakes in the code, but no test would see it if it did not: F3.

## 3. Every way out

- The price goes back on Busy, More, a covered or strengthened entry, a refused room and a poisoned look. The blockers are emptied in one place, after the loop.
- The tree's charge stays until the purge, as the card has it.
- `purge` that stops half way returns the store's error. Its charge stays until the `TxnLocks` drops, and then its reservations give all of it back. Entries behind a poisoned mutex stay; the store has stopped, so nobody is granted or waits.
- What is left behind in a healthy store is F1 and F2.

## 4. The public operations and the mutexes

`acquire`, `set_data`, `undo` and `rollback_to` hold nothing when they return, wait, charge, call `busy`, stop or wake. A shard and a partition are never held together. The pushes under a mutex have their room already.

## 5. The author's differences

- `against` public, NO KEY UPDATE at 5, six holders (12 places of 16 bytes are 192, above 177; five give 160), and the price at a poisoned look: all right.
- Difference 13, "nothing turns on when the clone goes", is wrong: F1.
- **OWN-MORE-KEEPS-BLOCKERS** is even less than the author says. The loop empties the list at its top before each look, so no edge is doubled; only the room asked for is larger by what the list held. Harmless.

## 6. The tests

- The proptest's model has its own table of conflicts, first seqs, uses and charges; I found no code of the table's in it. `conflicts()`, which uses `against`, serves two unit tests, each against the written-out table or the listed modes.
- It is one thread, and three live holders come up in 4 of 1,000 cases. That is thin, but the mutants that need several holders are caught elsewhere too.
- Sampling is enough for `t_two_holders`, the cycle, Deadlock and Poison: each mutant of theirs fails in 1,000 of 1,000 by the author's log, and the table's steps are single holds of one mutex.
- The harness switches threads only at `Primitives`, so "every schedule" says nothing about an `Arc`'s count. That is how F1 passed 82,235 schedules.

## For B-1c-B

No interface must change. Two things to know: `TxnLocks` dropped with entries before `Session::end` stops the store, so `Txn`'s `Drop` in `Open` must end the session first, as its card says; and `undo` bumps whichever session it is given.

## Follow-ups

**B-1b-A-F1 (PRE-RELEASE, one line in `TxnLocks::purge`; B-1c-B can take it).** T1 and T2 purge one tree. T2 lets the shard go before it drops its clone. T1 then takes the shard and counts three, its own clone, T2's and the directory's, and does not remove the tree; nor has T2. The table stays, uncharged, until another transaction uses that tree and purges, and for ever if the tree was dropped. No lock is lost. Put `drop(clone)` before `drop(shard)`, correct the comments (module docs: "cloned only under its shard's mutex" is not true of `purge`'s clone), and add a test on real threads, since the harness cannot see it.

**B-1b-A-F2 (PRE-RELEASE, `Holders::replace`).** `replace` takes ended entries out of a `Many` and never gives room back, and the purges that follow find nothing of theirs and do not either. So a row that is always held, such as a parent of many foreign keys, keeps the list of its busiest moment, uncharged, against L-7's `2n + 2`. Give room back in `replace` as `settle` does, with a test.

**B-1b-A-F3 (PRE-RELEASE, a test).** Add to `t_undo_wakes` and `t_rollback_wakes` a form in which the holder has KEY SHARE, strengthens to UPDATE and takes that back, while a waiter for SHARE sleeps (parked first). UNDO-RESTORE-NO-WAKE must fail it.

NIT: `acquire` checks that the session is the owner's; `undo` does not. The same line there would stop a wake that goes to the wrong transaction.
NIT: an `acquire` after `Session::end` answers `Held` for an entry that is free already; a caller's mistake that could stop the store like the others.

## Not run

The author's mutants, `contention` and `share_*`. A real B-1c-B on top. Another architecture than x86-64.
