Card: S-PHI
Class: spec
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate for spec card S-PHI on its rework 1. This agent wrote neither the card, its script nor the text, and is not the first gate.
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 1948ba0e65bf637ba612f82b5b593d0f70111d95
Mutants: DOUBT-FREES-PENDING -> model, and late_supersede and late_free on the A-7b-E prototype; OPEN-HOME-FREED -> model, and open_home_left_to_step6; LISTED-HOME-LOOKED-AT -> model, and late_mapleaf_supersede; HOME-OVER-NEWER, HOME-OVER-FREED -> model, and current_home_kept (in the log of A-7b-E's author, not run by this gate); LISTED-HOME-BY-SLOT -> model only (point 5)
Followups: none

## Verdict in brief
**MERGE.** The rework takes R1 to R8 in words that say them, and changes no other rule. The subject is `git diff 859e4d99 1948ba0e`. What the first verdict (`e33b2d2d`, REWORK) found right and this diff does not touch stands, and was not judged again. **S-PHI-F1 is answered by the rework** (R7) and is not opened.

## Gate run
- **Extract** by the GATE-PROMPT procedure; scaffold id `9169ad1f919eb03a84809229b74e0059dbf9f6ef`; no EXTRACT FAILED.
- **Run**, one, in the `gate` slot, `CPUWeight=10000`, 4 jobs, shared host, queued 17:21, ended 17:46 MST:
  `fresh-gate: commit 1948ba0e65bf637ba612f82b5b593d0f70111d95` / `fresh-gate: base 9169ad1f919eb03a84809229b74e0059dbf9f6ef` / `fresh-gate: checks passed (5290 files hashed in 5.25 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`, rc 0; 119 of 119 test rows ok. stderr: `sh: 0: getcwd() failed: No such file or directory`.

## 1. R1 to R8
| Item | Taken | Where |
|---|---|---|
| R1 | yes | §4.4: the settling passes over a pending home; why one can be pending; the supersede comes before the gate is given up |
| R2 | yes | the wrong half sentence is gone |
| R3 | yes | DOUBT-FREES-PENDING in §4.4, §15 and §15.1 at A-7b-E, test `late_supersede` |
| R4 | yes | §5.3 |
| R5 | yes | §9.2 names the second copies of page 0 and of a meta |
| R6 | yes | §13 step 2: a page allocated and never written |
| R7 | yes, both halves | §4.4 "The home a MapLeaf had from the open", §13 step 2, two mutants at A-7d |
| R8 | yes | §4.4, with LISTED-HOME-LOOKED-AT |

The rest of the diff is the two recommended mutants, the NIT of §4.3, one paragraph moved, the counts, the Status and the Changelog. R-1-memory is byte for byte that of `859e4d99`.

- **The order of the window.** The text gives one order: step 6 makes the slot pending, then the writer puts it in doubt. The other, in doubt after the settling and then pending by the same checkpoint's step 6, falls under the same rule, and the model walks both.
- **The gate argument is needed.** A model in which a flip may pass before the supersede frees a slot twice. The text now states the condition. The prototype keeps it in `evict.rs` and `free.rs` (read).

## 2. The model
`~/.cache/nv3-review/gate-S-PHI-2/model/` (`mk.py` makes `g.cpp` from the first gate's `m4.cpp`). It goes past that model's limits in these ways:
- **MapInner levels**, with a level added while a checkpoint runs, and each image read back from its root.
- **Four MapLeafs and seven LPIDs**, besides three small shapes. Several MapLeafs have their home from the open at once.
- **The map phase in single steps:** choose the source, read, re-check, write, then set the image ref and decide the listed home.
- **A MapLeaf's eviction in three steps**, with its frame free to change after the write, and the pending mark.
- **A sharper leak check:** a stale ref from the open no longer counts as an owner. It hid exactly the leak of R7's second half.
- **An open whose read of the previous free set fails.**

Results for the text as it stands:

| Run | Result |
|---|---|
| random walks, 90 to 700 steps, up to 20 checkpoints, four shapes | 107,000 walks, no violation |
| a crash at every sub-step of a checkpoint, then each kind of open that is possible there, then up to two more flips | 310,088 opens, no violation |
| every interleaving in breadth, one page, from an open and from a state whose stale home step 6 has freed | no violation in 4.4 to 6.8 million states a run, all states to depth 23 to 35; cut by time, not exhausted |
| the same with no checkpoint, two writers and crashes | exhausted, 65,671 states, no violation |

So within these runs every slot is freed once, never early and never never.

## 3. The ruling on open point 2
**Right as written, both halves, after a crash between any two steps.**
- *First half.* Every ref in an image has an epoch at most that image's id, and an eviction's ref carries a content epoch above it, after a fall-back too. So the epoch tells the two kinds apart.
- *Second half.* Without it the model loses the slot; the shortest trace has 23 steps after the stale home was freed.
- **NIT, §4.4.** "A MapLeaf that stays dirty in its frame keeps that ref" is not the only case. A clean MapLeaf keeps it too: a page allocated and never written, changed after every flip, has its image home recorded while its entry stays null. The map phase then rewrites the MapLeaf although nothing dirtied it. The conclusion holds, since the dirty page's pin keeps the MapLeaf resident and every way out changes the entry through `write_guard`, a free of a null entry included (§4.2). The model runs this case clean. If such a free did not dirty the MapLeaf, a freed slot would be read.

## 4. The new mutants
- Each is defined once in bold and stands in one invariant's row, on the card that can build it. None is equivalent: each fails in the model. A run of STALE-HOME-KEPT by script still fails as well.
- **LISTED-HOME-BY-SLOT under I-FREE-SAFE: the author is right**, and the first verdict was not. I-FREE-EXACT speaks of the persisted bitmap of image `k`. That bitmap comes from the built map, does not name the lost slot, and stays exact under the mutant. The row of I-FREE-SAFE says who frees which home, which is what the mutant breaks.
- `open_mapleaf_home` asks that the slot be "free or in an image" afterwards. That is the right wording (point 5).

## 5. A-7b-E's prototype
- **No contradiction between code and text**, read in `slots.rs`, `cmap.rs`, `evict.rs`, `step2.rs` and `freeimage.rs`: the settling, the whole-ref comparison, the epoch test against the opened image, the look at the list in the hold that sets the ref, and "current homes".
- **Its author's log:** the unchanged build passes `free_set` and `current_homes_race` (1,000 executions counted, 3 of them with a step 6 in the window).
- **Run by me**, the author's binaries of `home_race` without `current_homes_race`:

| Build | Fails |
|---|---|
| unchanged | `open_home_slot_reused` |
| DOUBT-FREES-PENDING | that one, `late_supersede`, `late_free` |
| LISTED-HOME-LOOKED-AT | that one, `late_mapleaf_supersede` |
| OPEN-HOME-FREED | that one, `open_home_left_to_step6` |
| HOME-BY-SLOT (the text's LISTED-HOME-BY-SLOT) | that one alone |

- **`open_home_slot_reused` fails on the unchanged build, and by reading the test is wrong, not the text.** It asserts that slot 3 is free right after the map phase. The map phase frees it with MapLeaf 0 and then writes MapLeafs 1 to 5, each to the lowest free slot, which is slot 3. The text allows that. Until the assertion is "free or in the image", the test does not show HOME-BY-SLOT.

## 6. Mechanics
- The Base texts and the script have the card's hashes. The script reports `26 + 12 edits applied`, and its output is byte for byte the committed files: S-STORE `7a42c6d4…`, 2,213 lines; R-1-memory `825d07db…`, 470 lines.
- Every text of the script longer than 60 characters stands in the card, white space aside, but for the script's own doc string.
- All nine Acceptance lines besides the gate exit 0 on a fresh clone of the tip.
- The author's `check.py`, run by me against the Base's text and against `859e4d99`'s: 195 rows, 384 mutants, 50 invariants, `OK`; 6 mutants more than at `859e4d99`.
- One commit on the first verdict's, one file, `docs/S-STORE.md`.

## What the next cards must know, beyond the first verdict
- **A-7b-E:** correct `open_home_slot_reused` as in point 5, then show that HOME-BY-SLOT fails it. In `e3bin/run.log` every row `<mutant>.race--skip current_homes_race` has `rc=1` and no output file, so those runs prove nothing yet. The names `late_free`, `open_home_*` and HOME-BY-SLOT differ from the text's.
- **A-7c:** nothing new. Step 6 may meet a slot that is in doubt, and makes it pending all the same.
- **A-7d:** the id that the epoch test uses is that of the image the open ends on. After a fall-back inside one open it must be meta `k−1`'s: with `k` left in it, homes written in epoch `k` would never be freed. A clean MapLeaf can hold a stale current ref too (point 3), so no code may take "clean" to mean that the ref can be read. `open_mapleaf_home` should cover that case.

## Not run, not modelled
- A corrected copy of `open_home_slot_reused` was prepared and **not built**: the `prio` queue was too long, and it could not change this verdict. The cause in point 5 rests on reading.
- The first gate's `gate_window` was not run; `late_supersede` and `late_free` cover its window.
- The model has two writers and one page a write. It has no reader's try of the gate, no I/O error, no WAL and no free-set radix. "Unread" there means the whole previous free set.
- The breadth searches were cut by time. The seven-LPID shape met few crashes with an older image.
- R4, R5, R6 and the NIT of §4.3 were judged by reading. The parts the rework did not touch, R-1-memory's numbers and SYNC-IGNORES-FAILED-MAKING among them, were not judged again.
