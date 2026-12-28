Card: B-1c-E
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code; the follow-ups B-1c-B-F2 and F3 carried out here are of its own verdict
Date: 2026-12-28
Gate-exit: GATE EXIT=0
Commit: 4579c0e7cef65591752fc40ee89ddeee2f86eaa2
Mutants: none of the gate's own; the author's are taken from their logs, whose lines I read for each
Followups: B-1c-E-F1

## Verdict in brief

The probe is right at every key by reading, and each way it can fail is told as S-STORE §9.2 asks. The fixtures judge what I-FAIL-STOP asks of a commit path. Of `commit.rs` only the module's comments changed. No interface has to change for B-1c-C. No reading left a doubt that a mutant would settle, so I ran no job of my own.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit 4579c0e7cef65591752fc40ee89ddeee2f86eaa2`, `fresh-gate: base 4c89be367da8d1bf11eb4ea9c33d5091498ff698`, `fresh-gate: checks passed (5588 files hashed in 1.54 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 188 of 188 ok in 354 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## 1. `newest`

- **The keys.** `seek_newest(k)` is the entry key at the highest ts, so the first of `k`'s group; `prefix(k)` ends in the terminator, so `a` is told from `ab` and from `a\0`, and the empty key from `\0`. All six kinds are in `t_newest`. After the last entry of a tree the seek gives nothing: `None`.
- **A tree that is not there or is being dropped** is `Read`, XX001, and the store goes on; the first is tested.
- **A provisional head** is `Read`, XX001. No test reaches that line: F1.
- **`Read` against `Stopped`.** The mark is looked at after the error, once, in one function through which every error goes. A store that another thread stops between the two is told as stopped, which is true by then. An XX000 that a read raises is marked by the store before it returns, so it is told as `Stopped` too.
- The answer can have a ts above `visible_ts` where the caller has no lock; the docs say what the caller must hold. B-1c-C's `busy` rule compares the ts itself.

## 2. The fixtures

- **A, B, C and D** are compared whole: the answer, unknown or aborted, the class, A's and B's ts; and `visible_ts` stands at 2, which is what catches a commit that goes on with A `off`. After it a session, a begin, a read and a checkpoint are refused. A hang fails by the 60 s.
- **What a wrong answer could still pass:** nothing asserts that C is parked when the mark comes; it has 16 ms on real threads. A lost wake of a lock's waiter is pinned by B-1b's own variant, and the common broadcast by `t_poison_wakeup_race`, so I ask for nothing.
- **The race:** since 5/6 the held sync is let go only after both sleepers are back, so nothing but the broadcast can end their waits. That is the right form.
- **The next open.** XX001 is what S-STORE §14.2 gives when image `k` fails and image `k−1` is not there or fails too. Here, by reading, both images hold the damaged slot, since the leaf was never written again. This build has no fall-back yet (card A-7d-F) and refuses in any case. The answer stays right once that card is built, but this test does not show it.

## 3. The two gaps the author names

- **Each half of XX001-NOT-POISON alone:** not a hole. Two marks for one fault are meant. The store's half stands alone where no commit path is above it, and its own tests (`btree_split`, `chain_owner`, `drop_tree`) assert the mark there. `stop_with`'s half serves errors that the commit path makes itself. If it left the mark out, the ticket or the phase would still stop the store, with XX000 in place of XX001: a wrong class, not a commit that goes on.
- **WAL-ERR-NOT-POISON with commits by hand:** fine. A `Txn` marks through `stop_with` as well, so only a caller without one can tell. The second form fails under it in 1,000 of 1,000.

## 4. `t_ckpt_pair_one_point`

The sampled form is enough. `flip` reads both numbers under one hold of `order`; the mutant that splits it fails 95 and 40 of 1,000 executions, first at execution 2 and 46, and the seed is fixed, so the suite fails each time. The judge takes the records' own ends and calls nothing of `flip`. The same race has a form in A-7c.

## 5. B-1c-B-F2 and F3

Closed, both. The key-changed put is on the 700-byte value, each delete is a moved one, `entries` keeps a chain's tag, and the model gives the tags from S-STORE §7.3 by itself. Both TAG mutants fail in the suite's part (`f23.out`). The three ignored wholes take every set at 1 to 7 loose, and were green: 11,340, 11,458, 5,866 and 47,735 states. The two NITs on the comments are done.

## The report

I held it against the logs after B-1c-B's wrong fmt line. The acceptance lines are in `final3.out`, on the tip, fmt included. Each mutant's failure is in the file it names.

## Follow-ups

**B-1c-E-F1 (PRE-RELEASE, tests; B-1d is the place).** Two things in `newest` have no test: the provisional head, and the tags other than a plain value and a plain tombstone. `t_newest` writes tags 0 and 1 alone, so a moved tombstone told as live, or a chain refused, would pass it. Give its ops both flags and a 700-byte value; B-1d, which gives the provisional head its rule, tests that.

NIT: `poison_tests.rs`: the first lines on `tick_model` belong to `t_gated_xx001_poisons_under_the_harness`; the census's doc says its first sentence twice.

## Not run

Any mutant of my own. The ignored tests. The two images' share of the damaged slot, which I have from reading. Another architecture than x86-64.
