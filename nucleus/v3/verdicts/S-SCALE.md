Card: S-SCALE
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate for spec card S-SCALE. This agent wrote neither the card, its script, the design nor the reading.
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 4c09fc60414be66a924158c26a78fcd866a22a16
Mutants: n/a (no code exists; the 38 new ones are judged in point 6, by model where one covers them and by reading otherwise)
Followups: S-SCALE-F1

## Verdict in brief
**MERGE-WITH-FOLLOWUPS.** I found no wrong 53200, no sleeper that nobody wakes, no grant over a holder and no change under a shared latch. One case is unsaid: what "When the pool is starved" asks of a caller that may not wait (F1). It harms no data and has one reading that agrees with today's code.

## Gate run
- **Extract** of `fresh-gate.sh` and `git-env.sh` from scaffold `9db4bb8e6d15637dec891d545687969299ffb23b`. One run, in the `gate` slot, `CPUWeight=10000`, 4 jobs, shared host, slot obtained 13:02, ended 13:36 MST:
  `fresh-gate: commit 4c09fc60414be66a924158c26a78fcd866a22a16` / `fresh-gate: base 9db4bb8e6d15637dec891d545687969299ffb23b` / `fresh-gate: checks passed (5275 files hashed in 6.15 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`, rc 0. No row failed.
- The scaffold moved to `b93190d962f71d0fb8111e90c5a1a6100c27f589` (three C-4-0 cards) during the run; it does not touch `docs/S-STORE.md`.

## 1. "When the pool is starved" (§5.4)
- **By reading** `acquire.rs` and `evict.rs`: with write-back, an acquisition that saw an unpinned frame fails only on a victim that was busy, kept or passed over for a flip, so "never 53200" is right there.
- **My own model** (`pool.py`, own engine, exhaustive): the whole acquisition with the victim's latch, the write of a dirty victim during which it can be pinned again, a close that fails, a frame that comes back free or loaded, stray additions, a flip that comes and goes, needless wake-ups; 14 fixtures with write-back and 13 without. All 27 pass: no deadlock, no thread that cycles alone while the others rest, no 53200 beside a clean unpinned or a free frame. Planted faults fail where the text says: UNPIN-SILENT, WAITER-AFTER-LOOK and UNPIN-WAKE-WITHOUT-LOCK in the pool that writes back only, UNDO-UNPIN-SILENT in both, STARVED-ON-SILENT-UNPIN with write-back, NOWB-UNPIN-SILENT without.
- **F1.** A caller that may not wait is given an answer only when every frame was pinned. If a frame was unpinned and busy, the text sends it to "looks again". Today's code answers "none" after its one sweep (`acquire.rs`, A4), as the author's model does, and a caller that holds latches relies on it (§5.3: it releases them and restarts).
- NIT: "a thread that runs alone obtains a frame, sleeps or answers by its next look" does not hold while another thread keeps the latch of an unpinned victim it is writing: my model shows the acquirer looking again until that latch goes. This is as today, and bounded by that hold (§5.3).
- NIT: "every frame was pinned" must be read to include frames that a thread holds without a pin (a reservation, a frame being loaded, the epoch reserve).

## 2. The pin word and the latch word (§5.1 to §5.4)
- **Latch, my own model** (`latch.py`): queue, bypass `K` 0 and 1, handed grants, both tries, a mark with its broadcast, a needless wake-up; 10 fixtures pass, with a withdrawal that takes only itself off the queue and, for the three mark fixtures, with one that takes the whole queue.
- **Pin:** "closed first, key before open" covers every change of key, content and marks I could find in the code: eviction, load, creation in a freed frame, free, §4.1's pin. Judged by reading and by the author's models (`pin`, `load`, `freed`, `dirty`, `panic`), run again; I wrote no model of my own for it.
- NIT: "nobody ahead of it" is stricter than the bypass that `K` allows an exclusive arrival today. SCALE-2A keeps `LatchCore`'s policy.

## 3. Shared descent (§6.2)
- **My own simulation** (`tree.py`): a real small B+tree at heights 1 to 4, fair latches, cold pages, splits to the root, packs, inner packs, collapse, LPIDs reused at once. 40,000 random schedules pass: right keys, no deadlock, no page changed without its latch, at most one change of way per operation. Random, not exhaustive.
- **Root that is a leaf, stale kind:** a stale Leaf costs one exclusive coupling, a stale Inner one restart. Both answer rightly.
- **Restart after a change:** none. The decision falls under the leaf's latch before the first mutation, where `leaf_step` stands today.
- **Chains:** a build or a free needs the leaf alone, which is what drafts A-5-B and A-5-C do. A-5-B's order fits either descent.

## 4. READING.md, and untouched sentences
- Findings 1 to 8 are in the text (Edits 12, 6, 3, 19, 18, 16 with 13 and 30, 18, 25). Notes 10 and 12 are in §5.4; 9, 11, 13 and 14 are with SCALE-2A, 2B, the order of cards and SCALE-QUIET; 15 concerned DESIGN only.
- I searched for restart counts, "exclusive" descents, the page table's lock and the hooks of §15. No untouched sentence is now false; §5.6's general sentence covers the counts.
- NIT: in §5.6 "That restart (§5.3) releases its latches" now follows sentences about the change of way; it means any restart.

## 5. The waiting sentences
- **A-6c-F4, two added rules: the code keeps both**, merged A-6c and A-6c-B at `0c4f759b94fb5afd93a717848aba270e1546f1a6` alike. `append_commit` admits before it takes the section; `append_chunk` admits before it reserves; under the section only the clock and the append lock are taken. The second rule holds because the section is private and no caller can hold it around a `Chunk` yet.
- **A-6c-F1's sentence** says what that verdict asked. The code is card A-6c-C's.
- **A-4c-C-F2:** its three points are in §15 and §15.1, and `t_latch_scope_load` is as the text describes it.
- **S-UPSILON's NIT** is right for an exclusive descent.

## 6. The 38 mutants
- Counted by a script of my own: 38 new, each in exactly one invariant row and one test row, none lost. MARK-BY-STORE and EVICT-LOAD-STORE are in bold twice, once at their rule and once in the test's list, with one meaning.
- **Killed in my models:** all of `t_unpin_wakes` but WAITER-NEVER-SLEEPS; all of `t_latch_fast_path` but CELL-AFTER-WORD; all of `t_shared_descent`. CELL-AFTER-WORD, WAITER-NEVER-SLEEPS, the gate's two and those of `t_pin_fast_path` I judge by the author's models and by reading. I found none equivalent.
- **WITHDRAW-SILENT** fails only if a withdrawal takes the whole queue, as the text says. With one that removes only itself it changes nothing (my model, both ways).
- **GATE-WAKES-ALWAYS** can be judged: with no flip a correct gate wakes nobody.
- **ROOT-KIND-STALE** can be judged by its count: 49,259 exclusive requests for an inner root in 10,000 schedules against 3,026 in 40,000 without it. The count is not 0 in a correct build, since a pin made before a split rightly says Leaf, so the test must count pins made after the split.

## 7. Mechanics
- The card's script gives the committed file byte for byte from draft 7.31 (`38 edits applied`); numstat `65 27`; one commit, one file, parent `9db4bb8e`. All nine Acceptance lines besides the gate: rc 0.
- The author's checker, run by me: 191 test rows, 374 mutants, 50 invariants, `OK`. It and my own counter both find 38 new mutants.
- **Author's models re-run**: `starved`, `latch`, `load`, `pin`, `freed`, `dirty`, `panic`, `unpin`, `gate`, `gate_mutex` and `descent`, each with every fault its output lists: the same results and state counts as the author's. The reader's `descent3` and `latch2` (the design alone) and `ownpass` agree with the reader's outputs too.

## Findings
- **S-SCALE-F1** (tier P, spec, one sentence; before SCALE-2B's code): §5.4 "When the pool is starved" says that a caller that may not wait answers that there is none after its one look, whatever it saw. The two NITs of point 1 can go with it.

## What the next cards must know
- **SCALE-3A:** count wake-ups, not only results; A-4c-F1 lands first.
- **SCALE-2A:** keep `K`'s policy; a withdrawal takes the whole queue and wakes. The test needs two sleepers beside a withdrawal.
- **SCALE-2B:** F1 first. `try_reserve` keeps its one sweep. `PinHit` and the table-locking hooks move to the fast path. I-FAIL-STOP's waiter form rests on a pin drop that meets the poisoned lock: use a last unpin with a waiter registered, since other unpins no longer take the lock.
- **SCALE-3B:** ROOT-KIND-STALE's count as in point 6. A first, shared insert sent back by damage ends at the height bound with 53200, so *Left open*'s XX001 needs an operation already descending exclusively.
- **A-6d, A-7c:** a call that reserves a `Chunk` under the section needs an admission of its own before it; `append_chunk` as it stands admits inside. Step 0 waits for nothing there.
- **B-1c:** the SSI mutex ranks before the section. Admission must lie on one side of it for every commit, or a holder of the mutex can wait for room held by a commit that waits for the mutex. By reading, not modelled.

## Not run
No code of the fast paths exists, so no shuttle run. Costs and the extra descent are unmeasured (SCALE-QUIET). The two-writers-one-chain race of §5.3 and A-5-B on a shared descent were read, not run.
