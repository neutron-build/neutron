Card: A-7c-A
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session abb07f09-5b64-40d4-b465-93a7d25f0503 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor any commit of the branch
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 10bf30616850c12d6579b588005961c858786d89
Mutants: on a test machine, `ckpt`, `ckpt_rules`, `ckpt_race`; the unmutated control passes. 15 of the implementer's 41, all caught: META-BEFORE-SYNC, FREE-EARLY -> matrix, sim_crash_at_every_yield, a_failed_checkpoint_is_the_last | FREE-ONE-GEN -> matrix, step_6_hands_over_exactly, superseded_while_pending and two others | RECYCLE-ONE-GEN, REPLICA-SKIP, WAL-SYNC-LATE, RECYCLE-EARLY -> matrix, every_call_fails_once and others | CKPT-T-VISIBLE -> matrix, sim_crash_at_every_yield, every_call_fails_once | FAILURE-UNMARKED -> every_call_fails_once, a_failed_checkpoint_is_the_last and two others | PANIC-UNMARKED -> a_panic_ends_the_last_checkpoint | SIDE-STOP-UNMARKED -> any_error_stops_the_store | PENDING-LOST -> step_6_hands_over_exactly, superseded_while_pending and another | DOUBT-FREES-PENDING -> superseded_while_pending | GCW-PRUNE-UNSEEN -> gc_w_is_recorded | ONE-CHECKPOINT-UNGUARDED -> one_at_a_time. The gate's own 11, and two of A-7b-F2's gate (H-): G-STEP6-BEFORE-STEP5, G-SYNC-DATA, G-STEP6-NO-CHECK -> a_failed_checkpoint_is_the_last | G-RECYCLE-BEFORE-STEP5, G-REPLICA-AFTER-STEP5 -> matrix and others | G-PANIC-NO-BROADCAST -> a_panic_ends_the_last_checkpoint | G-KEPT-FREED, G-KEPT-UNREAD -> matrix, every_call_fails_once, step_6_hands_over_exactly | on the tip with `free_set`: G-ERROR-NO-BROADCAST -> a_failed_checkpoint_wakes_the_waiters | G-MARK-ONE-COPY -> a_mark_between_the_copies_stops_the_second | H-MARK-FREESET-ONLY -> stop_after_a_map_pages_slot | H-NEXT-LPID-AFTER-LOOP -> new_page_beside_the_free_set | G-EPOCH-UNCHECKED UNCAUGHT (a defensive check; NIT)
Followups: A-7c-A-F2

## Verdict in brief
The order of steps 0 to 6 is §13's. After any cut I tried, one valid meta opened, no acknowledged commit was lost, and no write reached a page of an image that a durable meta, or the one before it, names. No fault in the card can lose data or give a wrong result. One follow-up is open, of class "other". Judged: 847a9f79..10bf3061 only. Sections 1 to 4 were measured on 69002600; 10bf3061 changes no byte of src/ (section 5). Every build, test and mutant ran on a test machine and ended with vm-rc=0, and so did the official check: fresh-gate.sh run on a test machine by vm-gate, base 847a9f79.

## 1. The order and the crash points
Read against §13, §12.6, §2.2, §2.3 and §4.4: `T`, `gc_w`, the WAL's cut and the root are read under the exclusive gate; both copies are checked before the first is written; the release and the recycling follow step 5's sync; a pending slot is one that image k-2 alone names.
The gate's judge has a disk of its own, in which each unsynced operation is by itself lost, kept or torn in any sectors, so two or more losses are covered, which the card leaves to SimEnv. Commits, applies and evictions run at random between the steps.
- 320 runs of 10 checkpoints: 362,218 crash states, 0 wrong; both the opened meta and the one before it recover.
- Each of the 72,059 page writes, 54,936 of them to a slot used before, was compared with the slots of every protected image: 0 hits.
- Against nine planted faults the judge failed eight. It lets REPLICA-SKIP pass, since one copy is enough without a media fault; the card's tests catch that one.
- All five page sizes at their real fanout, where the card's tests use 4 KiB alone: 568 states each, 0 wrong.
- Slots in use that neither the newest image nor the current map names, after 24 random runs: none.

## 2. Ruling 5 and its widening
Right under §9.2: "No logical failures" makes an error of a class that poisons nowhere an XX000 inside a checkpoint step, and item 4 asks for the mark after a panic. Each of the 32 calls of a whole checkpoint failed once: the store was marked each time, and new checkpointers, running and boot, made no call. A panic in each of the four CommitSide calls marks as well.
**One path is not marked**: a commit side that answers `Stopped(class)` with a class the mark cannot hold (22023, 54000, 55000). `Poison::mark` then does nothing, and `step` passes the error on. A new checkpointer ran after three of the four calls (all but `make_durable`). No lost data was seen, and by reading A-7c-B's draft its writer stops only with a class it takes from the mark; so A-7c-A-F2 and no REWORK.
**Can it stop a store for a caller's error?** `checkpoint` takes no parameter, and creation refuses bad ones before a pool exists. What is left is a pool with more threads than `callers` (the card's open point 1, a line of A-7c-B) and a checkpointer made from a wrong meta, which is an engine bug.

## 3. The matrix: 596 cuts for 597
Traced. This card's patch on caa748b0, the base without A-7b-F1, gives 597 cuts and 14,474 states, and its trace equals the prototype's line for line. With A-7b-F1 checkpoint 3 makes one page write fewer: the epoch copy of a clean MapLeaf, which draft 7.34 abolished (§5.6). A few other writes move between step 1 and step 2, and the states fall with the number of unsynced operations. Nothing that should be visited is missing, and the new path is visited: both mutants of the kept home fail `matrix`.

## 4. Kept homes
The implementer's reading holds. A kept home carries the epoch of the image being built, no image names it, and the map phase frees it and clears its place before the settling and step 6. I looked for a leak in the pool that starts at epoch 0, whose allocator takes epoch 0 for an open's: there is none, since creation's data phase has already moved the only MapLeaf to epoch 1.

## 5. The added commit, 10bf3061
Checked alone against 69002600: two files, `tests/ckpt_race.rs` and `tests/free_set.rs`, 120 lines added, none removed or changed, src/ identical. Its four tests close A-7c-A-F1 and A-7b-F2-F1. `ckpt_race` passes 6 of 6 and `free_set` 17 of 17. With each of the four mutants exactly one test of the two files fails, its own, and at the assertion that states the rule: no broadcast after the failed write at 8192; a second meta write at 1,052,672; a map page written after the stop; `next_lpid` 3 where the bitmap covers 2.

## 6. The `append_as_is` line (A-6c-B-F2)
A-7c-A does not owe it. The line guards store code that appends to the WAL. This card reaches the WAL only through `CommitSide`, and nothing it adds names `append_as_is` or `Appender`. A-7c's part belongs to A-7c-B, which puts the real writer behind `CommitSide`; its card has the line. I ran that line and A-6c-C's on this tip: both pass. A-6d owes its own when its card is written, and so do the A-7d cards that append.

## 7. The merged tree
All of nucleus-store, run on a test machine (vm-rc=0) on 10bf3061 merged with scratch/pass275, no conflict:
- at 654fd6cd (A-5-D, S-PSI and the C cards added), tree f162f78d: 67 binaries, 707 tests passed, 0 failed;
- before that at 51cef123 (A-2-0-F1, A-6c-B-F1, A-7b-F2, A-4b-C-F1, A-4a-F-F3), tree 6363bfe5: 66 binaries, 699 passed, 0 failed.
The 2 doc tests pass and clippy with -D warnings is clean on both. Other crates were not run on these trees.

## 8. Notes
- NIT: no test sees `steps` refuse an epoch that does not follow the last meta (G-EPOCH-UNCHECKED).
- NIT: G-STEP6-BEFORE-STEP5 and G-SYNC-DATA are caught by the list of failed calls alone, not by a crash state.
- Scope: the 18 files are all in Touch only. No `unsafe`, `unwrap`, `expect`, `panic!`, truncating `as`, TODO or `allow` in the added source lines.
- Null roots are ruled (A-2-0-F1) and not counted.

## Not measured
26 of the implementer's 41 mutants; a real file (`RealEnv`); the group-commit writer behind `CommitSide` (A-7c-B); media faults on the metas; random crashes with several threads at once; timings. My judge uses the merged open rule, WAL walk, page check and free-set reader, as the card's does.

## Follow-ups
A-7c-A-F1 (two rules of §9.2 seen by no test) is closed by 10bf3061, section 5.

**A-7c-A-F2** (other). `step` marks with the class of a `Stopped` error, and a class that poisons nowhere marks nothing, against `step`'s own doc and ruling 5. Mark XX000 in that case; the test is `any_error_stops_the_store` with `Stopped` of 22023, 54000 and 55000 at each of the four calls. Before or with A-7c-B, which brings the first real commit side.
