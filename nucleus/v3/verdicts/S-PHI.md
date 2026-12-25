Card: S-PHI
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate for spec card S-PHI. This agent wrote neither the card, its script nor card A-7b.
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 859e4d99c8df5705928a0574e55bd27b34549cc7
Mutants: n/a (spec text, no code; the new mutants are judged in points 1 and 6)
Followups: S-PHI-F1

## Verdict in brief
**REWORK.** §4.4's settling, as written, can free a slot that the previous image still names. One checkpoint later that slot is overwritten while the previous image must stay readable (I-TWO-GEN). Card A-7b-E's author found it while this gate ran, and my own model reproduces it from the text. The repair is small: the settling leaves a pending slot alone. The rest of the card holds. The rework list below is meant to be complete for this tip.

## The fault
A writer replaces a page's entry first and supersedes the old home afterwards (§4.4; `btree/free.rs`, `evict.rs`). It holds the gate throughout, but steps 2 to 6 do not need the gate. The deterministic script (`model/m2 scr 0 0 < model/late.txt`):
1. Image 1 names slot 1 for a page. The page changes, flip 2 passes, and it changes again. Its epoch copy is written to slot 4.
2. An eviction in epoch 3 sets the entry to slot 5 and has not yet superseded slot 1.
3. Checkpoint 2 runs through step 6: slot 1 is pending, because image 1 names it and image 2 does not.
4. The evictor supersedes slot 1. Its ref is of an earlier epoch, so it is held in doubt, and it is pending too.
5. Checkpoint 3 settles. Neither image 3 nor image 2 names slot 1, so the text frees it. Meta 3 is not synced yet, image 1 is still the previous image, and the FreeSet pages of image 3 are allocated next.

The text says "no pending slot is ever such a page's superseded home, or in doubt". Step 4 shows that this is false.

**The three changes of A-7b-E's author are right and enough for this fault.**
- *Settle only what is not pending.* My random walks with that change found no violation. Without the window they are clean too, and with the window and the text as it stands they fail within seconds.
- *At most one step 6 falls into the window.* True: the writer holds the gate, so no flip passes, and only the checkpoint of the last flip can still reach its step 6. The text should state that a writer supersedes before it gives up the gate, since the argument rests on it.
- *A claim or a free that waits there.* A claim writes epoch-`k` content only and has ended before the map phase, so it cannot be in the window. A free has the same window as an eviction, and the same repair covers it.
- *DOUBT-FREES-PENDING* must come back. The script above kills it. DOUBT-SURVIVES-REUSE stays out rightly: a slot in doubt is settled before the step 6 that frees it.

## Rework list
- **R1, §4.4 "Homes in doubt".** The settling frees a home that neither image names **and that is not pending**. Say why a home in doubt can be pending, and that a writer supersedes the old home before it gives up the gate.
- **R2, §4.4 "No current home is freed under its page".** Strike "no pending slot is ever such a page's superseded home, or in doubt; and".
- **R3, mutant DOUBT-FREES-PENDING** in §4.4, §15 and §15.1 at A-7b-E, with its test (`late_supersede`), and the counts, Status and Changelog.
- **R4, §5.3 "Why latching cannot deadlock".** "it takes a current MapLeaf's latch only after a written frame's latch" is false since this card: after the map phase, step 2 latches a current MapLeaf while it holds no other latch. That is harmless and must be said.
- **R5, §9.2 "Damage is never repaired by a guess".** The list of what the store goes on from leaves out the second copy of page 0 or of a meta that passes its checks (§2.2, §2.4). Read literally, it forbids what those sections require.
- **R6, §13 step 2.** "An entry that is null (the page was freed)" is incomplete. An entry is null too for a page that was allocated and never written (§4.1). Leaving it null is right in both cases.
- **R7, open point 2**, ruled as in point 2 below, both halves: a writer never frees the home the open gave, and "is the listed home the current one" compares whole refs, not slots. A mutant for each.
- **R8, a listed MapLeaf home** (§4.4). An evictor that replaced a MapLeaf's current ref can find its old home freed by the map phase before it looks. A build that treats this as a fault (XX000) poisons a healthy store. My model reaches that state. Take the clause and the mutant LISTED-HOME-LOOKED-AT that A-7b-E's author proposes.
- **Recommended with it:** HOME-OVER-NEWER and HOME-OVER-FREED. Both can be killed, and both protect an entry against being overwritten by the new part of step 2.

## 1. "No current home is freed under its page"
- **My own model** (`model/m.cpp`, `m2.cpp`, `m3.cpp`; written for this gate): three LPIDs in two MapLeafs, one of them made later; two gated writers, a checkpointer, evictions, claims, frees, crashes and opens, among them opens from the older meta. Every step checks that no slot of image `k` or `k−1` is free or overwritten, that no current home is free, pending or in doubt outside the window, and that each image reads back the content of its flip. The walks are random, **not exhaustive**.
- **The rule is needed.** Without it the model reaches a current home that is pending, with the window and without it, and one checkpoint later that slot is free.
- **With R1 the rule holds.** 5,200 walks; 23,600 with the MapLeaf's supersede as a step of its own; 15,200 long ones. Longer walks then found one leaked slot, which comes from open point 2 and not from this rule (point 2). With that comparison corrected, 142,000 walks of 220 to 400 steps are clean.
- **On the prototype: NOT RUN by me.** I wrote a test for the window and meant to rerun the author's loss probes with it, but the job stood in the `prio` queue for over 15 minutes and I took it out, since it could not change this verdict. I only read the author's `lost.log`. The gate of the rework should run both.
- **Its mutants**: DOUBT-NEVER-FREED, both halves of DOUBT-FREES-NAMED, and versions of HOME-OVER-NEWER and HOME-OVER-FREED fail in the model. Settling before the current homes are set loses nothing; it only frees later.
- **"Nobody reads the page through its entry while it stays there"**: I found no reader that does.

## 2. Open point 2: the home a MapLeaf has from the open
- It is the same kind of stale name, but not the same loss. Step 6 frees the image's slot while the MapLeaf's current ref still names it. The MapLeaf is resident by then, so no load follows the ref.
- **The loss comes only if a writer treats that home as an eviction home and frees it at once.** The model then loses an image's MapLeaf.
- **It can be ruled now.** A writer that replaces a MapLeaf's current ref frees nothing if the old ref's epoch is not later than the opened image's id; step 6 alone frees that slot. The model loses nothing with this (`pol=1`). An open that gives a MapLeaf no current home is clean too (`pol=2`), but contradicts §4.1 and §5.4, which let no load read an image ref.
- **The ruling needs a second half, which my model found** (`model/leak.trace`; seed 300023). The stale ref stays in the MapLeaf after step 6 has freed its slot. A claim can then write the MapLeaf's own epoch copy to that same slot. The map phase frees a listed home unless it is the current one, and `step2.rs:1011` tells that by the slot number alone (`home.slot != current.slot`). So it takes the stale ref for the listed home and leaves the slot used. No data is lost, but the slot is lost until the next open, which breaks I-FREE-EXACT. **The two refs must be compared whole, epoch included.** The seed that failed then passes.
- Today no open gives a MapLeaf such a home, so the code is not wrong yet. It becomes so with A-7d.
- If the rework leaves it open, it must be ruled before A-7d is cut.

## 3. W1 to W6 and R-1-memory
- **W1 to W4** agree with A-7b's `freeset.rs` and `freeimage.rs`: layout, refusals, slots taken one at a time, `next_lpid` read once, bits derived by comparison. Judged by reading.
- **The length refusal** refuses no right image: the file is synced before the meta that names its `slot_count`.
- **The new argument for the end of step 2** holds: each round places one page, and about `b` further slots are needed before one more page is.
- **W6's rewording** is right except for R1, R2 and R8.
- **R-1-memory:** I recomputed every changed number by hand, and all agree, among them 5,869 and 915,731 frames, the `B_min` values and the seven bits per slot.
- NIT: the reader also refuses an own page slot below 3, reserved or past `slot_count`, and nonzero bytes after the last bit. §4.3 could name them.

## 4. SYNC-IGNORES-FAILED-MAKING
- The text matches A-6c-C's `sync_ready`: it looks after the last `sync_data`, under the lock a making holds, and before `durable` moves. The frontier's new definition is right.
- There is no circle: neither a making nor a rename waits for a sync.
- A-6c-F3's ruling is covered. The rename half is A-7c's to build.

## 5. The decisions of 2026-12-24
- The 200 ms bound for `off`, the refusal before the flip and the rule on damage are said as decided, except for R5.
- S-SCALE-F1 and that gate's three NITs are done as asked.

## 6. Untouched sentences and mutants
- One untouched sentence of S-STORE is now false (R4). I found none in R-1-memory.
- Each new mutant is defined once in bold and stands in the right rows. None is equivalent.
- Of the two left out, one returns (R3) and one stays out.

## 7. The QUEUE rows
| Row | State | Where |
|---|---|---|
| S-PI-F1 | closed | §5.4 |
| S-MU-F1 | closed | §9.2 items 5 and 6, §13 |
| A-3c-SF | closed | §13 step 0, §4.1, §4.4, §4.5 |
| S-RHO-F1, F2 | closed | §5.6, §15 |
| S-KAPPA-F1 | closed | §9.2 items 3 and 4, I-FAIL-STOP |
| S-KAPPA-F2 | closed | §5.3, I-LATCH |
| S-LAMBDA-F1 | closed | §12.5 |
| S-LAMBDA-F2 | half closed | the text is in §15; what a read-only acquisition answers is left to card A-7d |
| S-LAMBDA-F3 | half closed | (a) and (b) done; (c) waits for A-7e's measurement |
| S-IOTA-F2 | closed | §2.3 |
| S-ZETA-F2 | half closed | S-STORE's part in §17; the D-8 plan part is left |
| S-SIGMA-F3, F6, F8, F10 | closed | §12.4, §12.5, §13; §5.3, §6.7; §14 |
| S-SIGMA-F9 | half closed | the text in §12.1 and §12.4; A-7c's code is left |
| S-ETA-F6 | closed | §12.5, §14 |
| S-TAU-F1 to F5 | closed | as their Changelog entries say |
| S-UPSILON's NIT | closed | §5.3 |
| A-4a-F-F2 | half closed | the text in §5.4; the test's part is left |
| A-4b SF-2 to SF-7 | closed | §6.2, §6.5; SF-1 concerned code only |
| A-4b-B SF-1 to SF-5, SF-8 | closed | §10.4, §6.5; SF-9 is a process note |
| A-4c-C-F2 | closed | §15, §15.1 |
| A-6c-F4 | closed | §12.4 |
| A-7a SF-2 and NIT-3 | closed | §15.1; its other SFs need no spec text |

## 8. Mechanics
- Base texts: the hashes and line counts are those the card names. The script's hash agrees, it reports `24 + 12 edits applied`, and its output is byte for byte the committed files (2,205 and 470 lines).
- Every text of the script longer than 60 characters stands in the card, white space aside.
- All eight Acceptance lines besides the gate exit 0. The author's `check.py`, run by me: 194 test rows, 378 mutants, 50 invariants, 66 tests, 4 new mutants, `OK`.
- One commit, two files, parent `9169ad1f`.
- **Fresh gate**, run from an extract of scaffold `9169ad1f919eb03a84809229b74e0059dbf9f6ef`, in the `gate` slot, 4 jobs, shared host. It was running when the finding arrived and was left to end:
  `fresh-gate: commit 859e4d99c8df5705928a0574e55bd27b34549cc7` / `fresh-gate: base 9169ad1f919eb03a84809229b74e0059dbf9f6ef` / `fresh-gate: checks passed (5289 files hashed in 5.68 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`. 119 of 119 test rows ok, 16:44 to 17:10 MST. The gate is green because the fault is in the text, which no test reads.

## Findings
- **S-PHI-F1** (before A-7d's words are cut): only if the rework does not take R7, the ruling on the home a MapLeaf has from the open.

## What the next cards must know
- **A-7b-E:** the settling must pass over a pending slot, and must not raise XX000 for one. Tests: `late_supersede`, `late_mapleaf_supersede`, `current_home_kept`.
- **A-7c:** step 6 hands over exactly the slots that image `k−1` names and image `k` does not. A failing recycling rename records itself where the sync looks, before it returns.
- **A-7d:** R7's rule, with the change of `step2.rs:1011` to a comparison of whole refs, before or with the open; §4.3's layout and refusals; free bits and FreeSet page slots come from the opened image; S-LAMBDA-F2's rest.

## Not run, not modelled
- The model has no MapInner levels, takes the map phase one MapLeaf at a time, and is random.
- Points 3, 4 and 6 rest on reading. The model covers point 6's four mutants of §4.4 only, not SYNC-IGNORES-FAILED-MAKING.
- The prototype's tests and my own `gate_window` were not run (point 1). The model stands alone for the fault, with the code read beside it.
- `pol=0`, `1` and `2` model rules for A-7d; no code for them exists.
