Card: B-1c-A
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-27
Gate-exit: GATE EXIT=0
Commit: b8688e9c79ea3170f9a1707cf5d6c0054f8526b5
Mutants: the gate's own, 15 in one job. Caught by the card's tests: VISIBLE-STORED-LATE, LARGE-ONLY-IF-NEXT, M-FROM-LAST-LARGE, LAST-FROM-W, SNAP-AT-NO-HIGH, SNAP-TWO-HOLDS, FRONTIER-M-NOT-SET, WAITERS-ONLY-OWN-TS | caught by the gate's tests alone: M-STORED-LATE, DRAWN-COUNTS, CLEAR-ONCE, TS-MAX-GIVEN | UNCAUGHT: WAIT-NO-POISON-LOOK, LAND-PAIR-OUT, OWNER-AFTER-SEQUENCER (see section 4)
Followups: B-1c-A-F1, B-1c-A-F2, B-1c-A-F3

## Verdict in brief

The code is right at points 1 to 4: I found no interleaving that puts `M` ahead of an apply, skips a hole, gives a ts out of WAL order or loses a wake-up. Two traps wait for the cards that build on it: a `Section` that is dropped after its record is in the WAL does not stop the store (F1, before B-1c-B), and `WriteSet::range` would drop an own read's error in silence (F2, before B-1a-B). F3 is tests.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit b8688e9c79ea3170f9a1707cf5d6c0054f8526b5`, `fresh-gate: base 6a6c9851ca6544425c16d5cf1bf4e6f05020a76d`, `fresh-gate: checks passed (5570 files hashed in 3.84 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 188 of 188 ok in 350 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## 1. What could lose an acknowledged commit

- **`M`.** `publish` alone writes both marks, under the prefix mutex, `visible_ts` first. A flip enters `large` in the same hold. A large commit that is committed and not flipped has a ts above `visible_ts`, so leaving it out of `large` gives the same `M` as C-T0 §3.5's formula. A flip or a finalize behind a hole changes nothing until the hole is done.
- **`M` never falls**, which `StoreWal::applied(M)` needs: a value passed late is never above the `T` that a flip reads afterwards. Two threads that call `applied` in the wrong order do no harm.
- **From the open to the first commit** both marks are the recovered frontier, set before the store's boot checkpoint can ask, and `last` is the same.
- The gate's every-schedule run of two commits that land at once ended: 149,255 schedules, both marks at 2 in each.

## 2. Timestamps

- The section is held through the append, and `last` moves only in `committed`. The WAL refuses a ts that is not above its own last one, so a mistake here stops the store and is not silent.
- A section that ends early without a draw leaves no hole. `u64::MAX` is never given; the last usable ts, `u64::MAX - 1`, can be done, flipped, finalized and waited for (run).
- A dropped `Ticket` or `Unfinalized` stops the store. A dropped `Section` after its append does not: F1.

## 3. Snapshots

Read and registered in one hold. `W` is published in the same mutex from `min(registered, M, visible_ts)`, so it cannot pass a snapshot. A ts above `visible_ts` or below `W` gets 72000. A release takes out one count.

## 4. The wait

- The flag is cleared, then the look and the entry are made in one hold of the mutex under which the prefix advances. So a wake is either seen by the look or comes after the clearing. The gate's every-schedule run of one waiter against the mark and its broadcast ended: 7,735,710 schedules in 274 s, the poison's error in each. (The same test ran into its 90 s limit beside each mutant and beside the second base copy, which says nothing about them.)
- **The neighbour of the woken-flag fault:** CLEAR-ONCE, the flag cleared before the loop and not in each turn. A signal of an earlier lock wait that comes late then makes the commit spin until it is visible. The code is right; no test of the card sees the mutant, the gate's does (F3).
- WAIT-NO-POISON-LOOK: without the look at the mark, a wait for a ts that is visible already returns `Ok` in a stopped store. The code has the look, no test needs it (F3).
- LAND-PAIR-OUT: the two guards around `land` cover a panic between the release of the prefix and the signals. No code there panics today, so nothing can show it without a hook (F3).
- OWNER-AFTER-SEQUENCER: the owner is set just after the sequencer is let go. No reader can tell yet, since the ticket is given afterwards; the SSI card, whose reads can, should test it.

## 5. The author's departures

- `Timeline::section` looks at the poison first: right. A section of a stopped store would only fail later.
- `wait/mod.rs`: visibility, the committed ts, `park_until_woken`. No behaviour of the lock waits changes. A timeline's signal that reaches a lock wait late makes it try again, as any stale wake does.
- The counter of real sleeps is under `cfg(test)`, is no scheduling point and counts just before the sleep, with the place's mutex held. Good.
- About 1 % is enough. The seeds are fixed, SNAP-TWO-STEP has its every-schedule form, and TS-AFTER-APPEND is refused by the WAL itself and comes again in B-1c-B.

## 6. The write set

`Merge` gives the first error once and nothing after it. If both heads are errors, the own side's is given and the other is not, as documented. In `range` an error would be lost: F2.

## 7. For B-1c-B

Nothing makes the commit path impossible, and no signature must change. F1 changes what a drop does.

## Follow-ups

**B-1c-A-F1 (FIX-NOW, in B-1c-B or before it).** `append_commit` hands the `Section` back with the record in the WAL. If the caller then returns early, for example by a `?` on the SSI map's insert, the section drops in silence. Run on the tip: the store is not marked, the WAL acknowledges the record as durable, the owner has no commit ts, a snapshot at 0 is granted, and only the next commit stops the store (`commit_ts 1 after 1`). The client can be told that a commit failed which a restart brings back. A section that has drawn a ts and is dropped without `committed` must stop the store: the mark before the sequencer goes, the broadcast after `outer`. A failed append has marked the store already, so nothing else changes. Test: `append_commit`, then drop the section.

**B-1c-A-F2 (FIX-NOW, before B-1a-B).** `WriteSet::range` ends with `.filter(|own| matches!(own, Ok((_, own)) if *own != Own::Nothing))`. An `Err` item does not match, so it is dropped, and a scan would miss an own row without an error, against the module's own rule. Today no item is an `Err`. Filter out `Ok((_, Own::Nothing))` alone.

**B-1c-A-F3 (PRE-RELEASE, tests).** (a) Two threads that land at once, both marks read at the end, every schedule (M-STORED-LATE: a stale `M` stored after the mutex is let go; `M` falls, and a flip can then stop the store). (b) A wake without a grant in a commit's wait (CLEAR-ONCE). (c) `wait_visible` for a visible ts in a stopped store (WAIT-NO-POISON-LOOK). (d) `next_ts` at the last ts (TS-MAX-GIVEN), and that a draw alone does not move `last` (DRAWN-COUNTS). (e) A panic between `land` and its signals, by a hook (LAND-PAIR-OUT). The gate's texts for (a), (b) and (d) are in `~/.cache/nv3-review/gate-B-1c-A/own_lib.rs`.

NIT: `Marks::frontier` can be called again, and two timelines can share one `Marks`; either would set the marks back. Say that it is called once.
NIT: `t_ack_waits_for_the_prefix`'s comment says three forms, there are four; the comment above `lost` describes another function.

## Not run

The author's own mutants again; the author's Acceptance lines beyond what the official check covers; the base's every-schedule forms. F2 is by reading. No crash test: there is no apply yet.
