Card: ENV-SYNCFAIL-1
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate (depth R) for ENV-SYNCFAIL-1. This agent wrote neither the card, its prototype nor the code.
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: fc2f45a98477e5ad2d78fccd3b521bbe29b41c1d
Mutants: SYNC-FAIL-KEEPS-VOLATILE -> sync_fail_is_healed_by_a_new_write_alone, SYNC-ALL-HEALS -> sync_fail_loses_a_length, SYNC-DIR-HEALS -> sync_fail_loses_names, SYNC-FAIL-REVERTS-VIEW -> sync_fail_loses_a_shrink, SYNC-FAIL-DRAWS-CRASH -> sync_fail_is_seeded_and_alone, LOST-CLEARED-WHOLE -> sync_fail_is_healed_by_a_new_write_alone, LEN-SAME-HEALS -> sync_fail_loses_a_length, LOST-LEN-CUTS-DATA -> sync_fail_loses_a_length, LOST-SHRINK-ZEROS -> sync_fail_loses_a_shrink, LOST-FAULT-FROM-VIEW -> sync_fail_then_a_media_fault, CUT-STAYS-LOST -> sync_fail_then_a_cut, KEPT-WRITE-IS-CANDIDATE -> sync_fail_then_a_media_fault, SYNC-FAIL-STAYS-ARMED -> sync_fail_numbers_the_syncs_of_one_life, CUT-KEEPS-LOSS -> UNCAUGHT (equivalent), DIR-LOSS-SURVIVES-CUT -> UNCAUGHT (equivalent), the gate's own 16 -> 12 caught, 1 equivalent, 3 UNCAUGHT (section 3)
Followups: ENV-SYNCFAIL-1-F1, ENV-SYNCFAIL-1-F2

## Verdict in brief
**MERGE-WITH-FOLLOWUPS.** The simulator loses what it says it loses, and gives nothing back that was not changed again. I found no state in which a later sync heals a lost byte, length or name, and none in which a change made after the failure and then synced is not durable. With nothing armed, base and tip have the same state. The follow-ups are one sentence of the contract (F1) and three properties no test pins (F2). Neither is a fault in the simulator's code.

## Gate run
- Extract by the GATE-PROMPT procedure; scaffold id `df137e41ec5c9e5c7aae01ea23c547486863f61e`; no EXTRACT FAILED. One run, `gate` slot, `CPUWeight=10000`, 4 jobs, shared host, 06:59 to 07:53 MST:
  `fresh-gate: commit fc2f45a98477e5ad2d78fccd3b521bbe29b41c1d` / `fresh-gate: base df137e41ec5c9e5c7aae01ea23c547486863f61e` / `fresh-gate: checks passed (5250 files hashed in 6.50 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`, rc 0. stderr: `sh: 0: getcwd() failed: No such file or directory`.
- Host smoke: none.

## 1. The model
**Method.** An oracle of my own (`oracle.rs` in the gate's notes) drives `SimDisk` directly. It keeps a state per byte (clean, written, zeroed, lost), per length and per name, and replays nothing. After a failed sync or a power cut it checks that the device is a legal resolution (each sector a prefix of its own history, a length only as far as kept data) and adopts it, so every knob setting and both `DirLoss` modes can be judged. It also covers writes through a handle whose file was removed, and every durable write's pre-image. **40,000 seeds pass**: 1,099,524 failed file syncs, 367,398 failed directory syncs, 183,006 power cuts, 4.2 million pre-images compared. Process crashes, two tasks and several handles are covered by the card's own model through `Sim`, not by mine.

**The three departures and three choices, judged:**
- *A failed `sync_data` loses an unsynced `set_len`:* right. E-DURABLE never promised that length, and the store may not guess.
- *A write heals its own bytes only:* right for the device. A page can leave the cache between a store's read and its next write, which then fills the block from the device. Only a read after that write could tell the difference: the simulator still shows the lost neighbour, where a real system would show the old one. The contract promises no more than the written bytes.
- *Two names after a lost rename and a durable one:* possible where directory blocks are written without a journal and the old and new entries lie in different blocks; a journal would not do it. By reasoning, not run. More hostile than ext4, and E-DURABLE says so.
- *Loss marked by comparing device and view, by sector:* right. Equal bytes marked lost change nothing.
- *Pre-images from the device over lost parts:* right, checked above.
- *Device bytes cut to the device's length at a failure:* as at a power cut.

**The other cases:**
- *Second handle or task:* its later sync returns `Ok` over the loss. Newer Linux reports the error once to every handle that was open; the simulator is more hostile, and a test can arm the second number too.
- *Removed after a failed sync:* a lost removal leaves the old name and old bytes; a file made again under it replaces it at the next `sync_dir`.
- *Second failure:* adds to the first, never hides it (G6 below).
- *Halted or crashed life:* the crash comes before the step, so such a sync has no number and draws nothing.
- *Media faults on top:* a kept write is no candidate. A LOST fault on an older durable write under a lost range changes the view too, as media faults always did here.

**What this simulator does not show** (limits, none new in the code):
- **The view never goes back to the device's bytes while the store runs, or between two lives.** The card excludes it. It is a real case: published work on fsync failures reports that Btrfs returns to the old contents at once, while ext4 and XFS keep the new ones (from search extracts; I did not read the paper). F1.
- A failure after which a bare length, or the zeros of a cut, did reach the device: they are always lost, at every knob setting.
- `create_dir("wal")` is durable at once, so a failed `sync_dir("")` cannot lose it (S-ENV states this limit).
- A failure in one file never touches another file or directory.
- A write that failed in the background and was never reported, because its process had died before it synced.

## 2. Nothing armed
Verified another way than the implementer's digests: base and tip are linked into one program and driven in lockstep, and the whole `Debug` text of `SimDisk`, every private field included, is compared after each step. The tip's empty loss fields are taken out first, and must be empty.
- `Sim`: 3000 seeds, 24,000 lives of one to three tasks with crashes, power cuts in both modes, media faults and heals; also trace, yields, results and halts. Equal (4.19 GB of text).
- `SimDisk` alone: 200 seeds, 32,000 states, and the crash stream's state after each. Equal.
- By reading: `resolve_writes`, `resolve_dir` and `apply_op` are the old code with the same draws in the same order. The operation list is now emptied before the loop instead of after it, which nothing can see.

## 3. The tests and mutants
- **The model test is independent enough.** It replays a log of changes over what the device held at the last failure; the product masks ranges over the view. It runs at all-lost and all-kept knobs only, with `DirLoss::Independent` only. My oracle covers the rest.
- **The card's 13:** all caught, by the tests the card names, except that SYNC-FAIL-STAYS-ARMED no longer fails `sync_fail_model`, as the report says. CUT-ZEROS-HEAL and STALE-TAIL-KEPT, of the implementer's own: caught. I did not run the implementer's other nine.
- **CUT-KEEPS-LOSS and DIR-LOSS-SURVIVES-CUT are equivalent.** After a cut the view is the device. A range left marked holds equal bytes, and every operation that changes the view there unmarks it; for names, applying the later operations to equal names gives the view. My oracle passes both (1500 seeds).

| Gate's own | Suite of nucleus-env | Oracle |
|---|---|---|
| G1 GROWTH-ZEROS-STAY-LOST | sync_fail_model | fails |
| G2 SYNC-DATA-CLEARS-LOSS | sync_fail_model | fails |
| G3 NEW-LIFE-HEALS | sync_fail_loses_a_length and 3 more | not covered |
| G4 SYNC-STREAM-RESTARTS (each life draws the same failure) | **UNCAUGHT** | not covered |
| G5 DIR-FAIL-ALWAYS-PREFIX | sync_fail_loses_names, sync_fail_model | not covered |
| G6 SECOND-FAILURE-FORGETS-FIRST | sync_fail_model | fails |
| G7 LENGTH-KEPT-ON-FAIL | sync_fail_loses_a_length, sync_fail_model | fails |
| G8 PRE-UNLOSE-FIRST | sync_fail_then_a_media_fault | fails |
| G9 UNLOSE-SECTOR | sync_fail_model | fails |
| G10 CREATE-OVER-LOST-REMOVE-DROPPED | sync_fail_model | fails |
| G11 FAILED-DIR-KEEPS-OPS | sync_fail_loses_names, sync_fail_model | fails |
| G12 LOSE-WHOLE-FILE | survives, equivalent (marks equal bytes) | passes |
| G13 LOST-LEN-IGNORES-SYNCED-DATA | sync_fail_model | fails |
| G14 REFUSED-SYNC-COUNTS | sync_fail_numbers_the_syncs_of_one_life | not covered |
| G15 FAILED-FILE-SYNC-NEVER-TEARS | **UNCAUGHT** | not covered |
| G16 F-CRASH-DRAWS-ONE-MORE | **UNCAUGHT** | not covered |

G4, G15 and G16 are F2. The delivered code is right in all three: by reading for G4 and G15, by section 2 for G16.

## 4. The contract text
- **True of all three backends.** SimEnv does what it says; MemEnv's syncs never fail for a loss; for StdEnv it only withdraws promises. "Only what is written … anew … is covered" promises what a completed sync always did.
- **One thing it leaves implicit:** that a read after the failure may also return the old bytes (F1). "Promises nothing, then or later" covers it, so no sentence is false.
- **S-UPSILON (9f0c1152): no clash.** I-OPEN-TRUST has the same premise. §4's growth rests on "a written slot carries its length", which holds here after a lost length too. Step 5's zeros are new writes and heal. A segment made again after a lost removal replaces the old file at the next `sync_dir`. §14 already allows for bytes read once and gone at the second read; this simulator cannot make that case.

## 5. Scope and mechanics
- Five files, all in Touch only; `lib.rs` and `env.rs` (the trait) doc lines only; no manifest change, no `unsafe`, no `unwrap`, `expect` or `panic!` outside the test file.
- New public names: `Sim::fail_syncs`, `LifeOutcome::syncs`, `SimDisk::fail_sync`, `SimDisk::fail_sync_dir`, all under the `sim` feature and in the card. The gate's api-surface step passes.
- Acceptance 1 to 5 in the clean worktree: rc 0 each. Counts 11, 22, 26, 40, 8, 1, 10 (new), 21. Line 6 is the fresh gate.
- Size 1189 added and 110 removed against the card's 840 and 110. The test file is 778 lines, mostly the model. It found two faults of the prototype, so the excess is accepted.
- Both faults of the prototype that the report names are real: CUT-ZEROS-HEAL and LOST-FAULT-FROM-VIEW fail tests that state what the contract needs.
- NIT: one line of S-ENV's "Failed syncs" is not wrapped.

## Follow-ups
- **ENV-SYNCFAIL-1-F1** (precedes A-7d). E-DURABLE should say that after a failed sync a read, in this life or a later one, may return what was written or what the device holds, and may change from the first to the second between two reads. F-SYNC's "That is what Linux filesystems leave after a failed writeback" should name the filesystems it holds for, and name this case as not simulated. Doc lines only. A simulated eviction stays a later card, if a rule needs more than a hook.
- **ENV-SYNCFAIL-1-F2** (precedes the seeded sweep of A-7d's `t_sync_fail_restart`). Tests only, for the three uncaught mutants: failures in two lives of one seed must draw differently (G4); at tear knobs a failed file sync must leave some sector at an earlier written image (G15); and the crash stream's draws for one fixed fixture must be pinned, in both `DirLoss` modes (G16, a gap older than this card).

## What the next cards must know
- **A-7c:** nothing to wait for. A failed sync of `wal/` loses every unsynced name there, whoever made it, and another task's later sync of `wal/` returns `Ok`.
- **A-7d:**
  - "Loses all it covered" needs knobs 0/0 and `set_dir_loss(DirLoss::Independent)`; the default `Prefix` keeps a drawn prefix of the names even at 0.
  - Take the range to sweep from `LifeOutcome::syncs` of a run with the same seed and body. Arming lasts one life, the open's life included.
  - Between lives, omit `power_cut` for a restart. A cut ends the loss.
  - `set_len` to the length a file already shows heals nothing; a write does, for its own bytes.
  - Bytes that vanish between two passes, and a lost `mkdir`, need a hook.

## Not run
The implementer's other nine mutants. A test on a real filesystem with failing writes. The drafter's evidence on A-6c's writer. nucleus-store's suites apart from the fresh gate's test step. A run of the lockstep of `SimDisk` over 4000 seeds was cut off by its time limit and gave no result; the 200 seeds above are a later, complete run.
