Card: B-1c-C
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code; the follow-up B-1c-B-F1 carried out here is of its own verdict
Date: 2027-01-01
Gate-exit: GATE EXIT=0
Commit: 47955b2f37270034fd2a71ce0b89e7ac06ff502c
Mutants: 8 in code: 6 caught, INSERT-TOMB-40001 and MOVED-DROPPED not (F2); the author's others are taken from their logs, not run again
Followups: B-1c-C-F1, B-1c-C-F2, B-1c-C-F3, B-1c-C-F4

## Verdict in brief

I found no fault in the operation loop, the reads, the ending of a transaction or the commit path, by reading and by the runs below. The test that stands for the milestone has one: its sweep does not judge every crash state, and the count it prints is not a count of distinct states (F1). I repaired the sweep in a copy and ran the whole again. **Each state that the disk model gives was then judged once, 13,947 on the slow disk and 9,495 on the fast one, and none was wrong.** So the milestone holds on this tip, by that run and not by the numbers in RESULT.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit 47955b2f37270034fd2a71ce0b89e7ac06ff502c`, `fresh-gate: base 4579c0e7cef65591752fc40ee89ddeee2f86eaa2`, `fresh-gate: checks passed (5595 files hashed in 1.61 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 190 of 190 ok in 434 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

`t_milestone_1` sixty times on the tip (`runlogs/vm-B-1c-C-flake.out`, the orchestrator's run): runs=60 bad=0. The `reached` that was red before the last commit did not come back.

## The sweep (F1)

Four walkers each walk the whole log. A state is judged by the walker `n % 4`, where `n` should be the state's number. But `next` is one atomic that all four draw from, so `n` is the order in which the threads happened to ask. The card's prototype had a counter in each walker. I let each walker number the states itself as well, and compared:

| Run | States that exist | Judged, as printed | Distinct | Never judged |
|---|---|---|---|---|
| the ignored whole as shipped, 8 seeds | 12,982 | 25,339 | 12,094 | 888 (6.8 %; 78 to 173 a seed) |
| the whole, a counter in each walker, slow disk | 13,947 | 13,947 | 13,947 | 0 |
| the same, fast disk | 9,495 | 9,495 | 9,495 | 0 |
| the suite's part as shipped, seed 1, second run | 1,432 | 846 | 660 | 772 |

The suite's part is meant to leave two states of three out, so its last column is no fault. But which ones it leaves out changes from run to run, and a failure could not be made again. The repaired whole takes less time than the shipped one (286 s against 362 s here).

## 1. `step`

- **Nothing read before a wait counts after it.** `acquire` looks anew after each wake, `busy` reads `newest` and `visible_ts` at each call, and `checked` runs once `acquire` has returned. `S` is the statement's and is never taken again.
- **KEY SHARE is the one mode under which an apply to the key can be in flight,** since it goes beside NO KEY UPDATE. What such a holder can add is a plain live version, which conflicts with nothing; a tombstone below an insert is seen all the same. So the walk is right there too.
- **Every end but Applied goes through the one `undo`.** An error inside `acquire` leaves nothing, as B-1b-A has it. A failed `set_data` leaves the layer, but that error stops the store.
- **The rules** are C-T0 §5.1's: 40001 at RR and 0A000 at RC for a version above `S`, live or tombstone; an insert is never refused with 40001 and looks at any ts; 27000 and Revisited by the top layer's `data_seq`, which lock-only layers carry on.

## 2. `ending`

Statement, get, scan, write and lock each have one inner call and `ending` after it; none has another way out. `commit` takes the phase first. After an error the write set is empty, the session has ended before the purge, the snapshot is let go, and the later answers are 25P02. A second `end` does nothing. A statement of another transaction, or one kept after its own has ended, stops the store, as the card asks. A panic in a scan's callback leaves the transaction open and unharmed; its drop aborts it.

## 3. get and scan

Own reads end at `st.seq`. A version above `S` leads to a second seek in the same group. Bounds are compared on decoded keys, the scan goes on at `Excluded(last)` on both sides, crossed bounds give no row, and chains are read whole. The callback runs with no latch held. It cannot write: the scan borrows the transaction; the caller writes between two calls. A callback that breaks at the last row gets `true` and then an empty call, as the docs say.

## 4. The judge

It is independent where it must be: the states come from what the sessions were told, and `ops.rs` is used only to read the reopened store, against those states. It holds the reads, the lost update, KEY SHARE, the locks and the snapshots as the card says. What a wrong build could still pass:
- **An operation that lies about its own answer.** `Revisited` and `Skipped` are dropped, and a refusal does not say which operation it met. `t_history` stays green when an earlier statement's row is called Revisited, and when an insert gets 40001. Directed tests catch the first and the live half of the second; the tombstone half nobody does (F2).
- **Lost tags** (moved, key-changed), which no value shows. B-1c-B's crash test judges them through the commit path; `Write::Delete { moved: true }` through `write` has no test (F2).
- **DONE-BEFORE-APPLY**, which B-1c-B's own test catches.

The suite's 26 commits are a guard against a later break, not the proof. The proof is the whole, and nothing runs it: no script calls the ignored tests (F3).

A wider run of my own, 60 transactions a session, 80 more keys, half the values 3,000 bytes, fast disk, 3 seeds: 133 commits, 4,139 of 24,788 states judged (every sixth), none wrong. I did not measure whether the pool had to evict.

## 5. The slow disk

It hides nothing that I saw. The pause lies before the call takes effect, with no lock held, so it widens the gaps at the disk and lets orders between two steps of the processor alone become rarer. `t_history` keeps the fast disk, and the whole on the fast disk was green. The slow one is needed for DONE-BEFORE-SYNC. The whole before a release should have both (F3).

## 6. B-1c-B-F1

Closed. `begin` refuses a page size that is not the store's before anything is begun, and each tree of the record is looked up before `admit`, entry deletes too. The author's two mutants failed, each with the next open refused, which is the state the finding named.

The record bound: **change the text, not the code.** `run` compares the length with the store's own longest before the append, whatever the caller said. A larger bound of the caller's only moves the 54000 from the write to the commit; a smaller one refuses earlier (F4).

## 7. The older tests

Calls alone. Every change in `tests.rs`, `poison_tests.rs`, `stop_tests.rs` and `newest_tests.rs` is `begin` with a `How` or `commit` as `commit_as` with the same mode; no assert, count or ignore changed.

## Mutants of the gate

One job on the laptop (`gate-B-1c-C/mut.py`, `mut.out`), the last three with the repaired sweep:
| Mutant | Result |
|---|---|
| REVISIT-EARLIER: a row that an earlier statement wrote is Revisited | `t_revisit` fails; `t_history` 0 bad of 400 |
| INSERT-LIVE-40001: an RR insert over a live version above `S` gets 40001 | `t_unique_after_wait` fails; `t_history` 0 bad |
| **INSERT-TOMB-40001: the same over a tombstone above `S`** | **not caught** by tests/ops, the crate's ops tests or `t_history` |
| **MOVED-DROPPED: `Write::Delete { moved: true }` written as not moved** | **not caught** by the same |
| TOMB-NO-CONFLICT: a tombstone above `S` is no conflict | `t_key_share` fails; `t_history` 79 bad of 400 |
| ACK-NO-SYNC | `t_milestone_1`, seed 1 |
| DONE-BEFORE-SYNC | `t_milestone_1`, seed 1: "2 was told, 1 is there" |
| SYNC-TRUSTS-LOWER: no sync if a lower commit is not done | `t_milestone_1`, seed 2: "10 was told, 9 is there" |

## Follow-ups

**B-1c-C-F1 (FIX-NOW, test; before anything is said in public on the strength of `t_milestone_1`, and before another card copies the sweep).** In `sweep` of `tests/milestone.rs`, count the states in each walker, not in one shared atomic. Let the test assert that the distinct states judged are those meant: all in the whole, the fixed third in the part. Then run the whole again and put its numbers in place of RESULT's.

**B-1c-C-F2 (PRE-RELEASE, tests; before B-2d builds on `checked`).** An RR insert over a tombstone above its snapshot succeeds (C-T0 §5.1 "never 40001 from n alone"). A moved delete through `write` has the moved tag in the store. The history notes the kind of operation of a refusal, and Revisited and Skipped as events, and the judge holds each to its reason: 40001 and 0A000 never at an insert, 23505 only there, 55P03 only with NOWAIT.

**B-1c-C-F3 (PRE-RELEASE).** Nothing runs the ignored wholes. Name who runs them and when: at the least after each card that touches the commit path, the operations, recovery or the checkpoint, and before a release. For a release I want, on the release's own commit: the whole on the slow and on the fast disk with seeds that were not used before; a wide run, with a pool small enough that it must evict, shown by a count; a run that crosses a WAL segment; four sessions, not two; and cuts during the recovery itself.

**B-1c-C-F4 (PRE-RELEASE, spec).** C-T0 §3.1 step 1: the key's bound is the store's; the record's length is compared with the store's own longest before the append, and a caller may set a lower bound.

NIT: `t_milestone_1`'s doc says "every third state of each cut"; the third is taken over the whole log. `Txn::lock`'s doc speaks of "a put's or a delete's version rule" where it means the lock's.

## Not run

The author's other mutants again. The 1,000-execution PCT wholes and the 10,000 rounds. Cuts during recovery. Whether the wide run evicted. Another architecture than x86-64, the release profile, a real disk. C-T0 was read only where it bears on the seven points.
