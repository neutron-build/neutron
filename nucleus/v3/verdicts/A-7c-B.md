Card: A-7c-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session abb07f09-5b64-40d4-b465-93a7d25f0503 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 16ecc94f45d7b3ce72fa31fd2531aff90b431ff8
Mutants: on a test machine at opt-level 1, against `ckpt`, `ckpt_race`, `ckpt_wal`, `ckpt_wal_race`, `wal_race`, `wal_leaf`, `wal_writer`; the unmutated control passes. The card's 35: all caught, each by a test the card names. The gate's own 18: H-RECYCLE-NEW-START, H-RECYCLE-BEFORE-STEP5 -> matrix, t_wal_start and others | H-RENAME-NO-SYNC -> t_ack_prefix, no_making_after_a_failed_rename and others | H-DROP-ONE-MORE -> flip_against_a_model, matrix and others | H-COMMIT-OVER-MEMBER, H-MEMBER-PREV-HEAD -> flip_against_a_model, t_ckpt_pair_one_point | H-APPLIED-NOTHING -> a_forgotten_commit_is_an_error | H-DURABLE-AT-END -> t_ack_prefix, turns_without_a_failure and others | H-RECYCLE-AFTER-FAILED-MAKING -> turns_with_a_failing_making and others | H-STOP-LOSES-CLASS -> one_failure_wakes_both | H-CALL-AS-CLIENT-READ -> t_gated_xx001_poisons and others | H-START-SEG-NO-DIRSYNC -> matrix and others | H-ACK-PAST-MARK -> a_failure_of_the_pool_reaches_the_waiters | H-TARGET-AT-HIGHEST-ONLY -> a_rename_waits_for_a_making | H-FLIPPING-STAYS UNCAUGHT (A-7c-B-F2) | H-TOLD-BEFORE-WAL UNCAUGHT, equivalent | H-RECYCLE-NOT-GUARDED, H-STEP1-NO-RECHECK UNCAUGHT (NIT)
Followups: A-7c-B-F1, A-7c-B-F2, A-7c-B-F3

## Verdict in brief
I found no way to lose or tear an acknowledged commit, by reading or by running. The order of WAL sync, data, metas and recycling is §13's over the real writer, and a failure on either side stops both. Three follow-ups, none of them data loss, a wrong result or security. Every run was on a test machine and ended with vm-rc=0; the official check is fresh-gate.sh run on a test machine by vm-gate, base b3e468c6.

## 1. Acknowledged commits and crashes
The gate's judge of A-7c-A, with a disk of its own on which each unsynced operation is by itself lost, kept or torn, now over `StoreWal`:
- one thread, commits, applies and evictions at random between the steps: 160 runs of 10 checkpoints, 206,152 crash states, 0 wrong; none of 36,676 page writes hit a slot of a protected image;
- real threads, two committing, one applying, beside five checkpoints: 160 runs, 1,110 renames, 50,117 states, 0 wrong;
- the same with one failing call: 1,200 runs, 1,099 of them hit it, 172,104 states, 0 wrong (section 3);
- the flip against my own reading of §12.6, with chunked, unfinished and whole transactions, gaps in the ts, and `applied` between the read of `T` and the entry: 3,381 flips, 1,095 renames; 19,386 walks from the two newest starts after a power cut, 0 wrong.
In the card's own mutants and in mine, each fault that loses a commit is caught.

## 2. Order, turns and commits beside the four calls
- `flip` reads position, `ts_hi`, head and both terms of the start in one hold of `order` and `section`. The pair is the head after the hop's `SegmentEnd`. `flip_begins` closes the window that §13 step 0 names.
- Step 6 is bounded by the previous meta's start and refuses a bound above `durable_end`. A file handle of a renamed segment cannot be used again: the sync that moved `durable_end` has dropped it.
- Source, target, rename and directory sync lie in one hold of `handles`, with the makings. The target is above the append position's segment, read in that hold.
- The table of deadlocks holds. I looked for a holder that waits for something not in its row: an admitted committer waits for `order` holding neither gate nor buffer mutex, and an appender under the shared gate writes the full buffer itself.

## 3. Failures
Each of `write_at`, `sync_data`, `sync_all`, `sync_dir`, `rename`, `list_dir`, `open`, `set_len` and `read_at` failed at random places; a failing write left nothing, half or all of its bytes, and a failing rename had happened or not. Every ack stayed true. The store was marked 58030 each time, but for 89 failed client reads, which §9.2 leaves unmarked. After the mark a checkpoint, a commit, step 1 and step 6 were refused with no call made.
**A-7c-A-F2 is closed**: `Stopped` with 22023, 54000 or 55000 marks XX000 at each of the four calls. One neighbour of it is left on the commit path (A-7c-B-F1).
**The wake.** The writer's queue is the last of the broadcast and comes before `told`. A waiter looks at the mark under the mutex that `wake` takes, so none is missed. Setting `told` first is equivalent: that walk still goes on (A-4c-F1's NIT-3).

## 4. The last segments
Commits into the last segment below 2^64 are acknowledged; the next is refused with nothing reserved. A recycling that finds no name above it answers `Invalid`, which stops the store after step 5: nothing is lost, and no store gets there. NIT.

## 5. Follow-ups that the card closes
A-7c-A-F2, A-6c-B-F1-F1 (three refusals in `every_entry_is_a_leaf`) and A-7c's part of A-6c-B-F2 (the Acceptance line passes on this tip). A-6c-C-F1 too. The edits to older tests drop no assertion.

## 6. The cost of `ckpt_wal_race`
**Fewer executions: no.** 1,000 is the harness's floor for a sampled search, and the card's own shares (0.2 % for one mutant under the random scheduler) leave no room.
**An optimized test profile changes nothing that these tests check.** `debug-assertions` stay on, and overflow checks with them. The schedules come from seeds and yields, not from time: with and without it, `ckpt_wal_race` renames 1,836 segments, `ckpt` visits the same cuts and states, `ckpt_wal` the same 389 calls and 4,012 flips, and `wal_race` runs the same number of executions in each test. Only tests on real threads see other timings.

| | as it is | nucleus-store at 1 | dependencies at 1 too |
|---|---|---|---|
| `ckpt_wal_race` | 169 s beside three others | 79 s beside three | 29 s beside one |
| `wal_race` | 69 s | 25 s | 2 s |
| whole crate, four at once | not run on this machine | 390 s, 775 pass | 192 s, 775 pass |
| first build | not measured | 169 s | 193 s |

In the official check it took 177 s of 836 s.

## 7. Notes
- NIT: H-RECYCLE-NOT-GUARDED and H-STEP1-NO-RECHECK differ from the code only between a stop and the mark that `step` makes next.
- NIT: `Known::step` sets `acked` to the last ack logged, not the highest; with two committers the card's judge then asks for less. Mine keeps the highest.
- Scope: 18 files, all in Touch only; no `unwrap`, `expect`, `panic!`, `unsafe`, `as` cast, TODO or `allow` in the added source.

## Not measured
A real file (`RealEnv`); the real apply frontier and commit waiters (B-1c); media faults; power cuts beside two checkpointers; more than one failing call in a run; any time of a commit or a checkpoint; the profile's effect on other crates; Miri and sanitizers.

## Follow-ups
**A-7c-B-F1** FIX-NOW (other; B-1c builds on it). `StoreWal::append_commit` says that the store has failed after any error. If `next_ts` fails with 22023, 54000 or 55000 it has not: nothing is reserved, no mark is made, and the next commit and checkpoint succeed. §9.2 "No logical failures" makes such an error on the WAL path XX000. Nothing is lost, but a caller that trusts the text may leave a half-made commit behind in a living store. Change: in `StoreWal::call`, replace an error whose class does not poison in an operation by `Internal` before `raise`, as `Pool::fail_stop` does; test: `next_ts` failing with each of the three. Or, if B-2a wants a refusal there, say so in the text. Before or in B-1c.

**A-7c-B-F2** PRE-RELEASE (other; tests). (a) Nothing sees that `flip` ends the announcement: if `flipping` stays set, `applied` forgets nothing more and each commit keeps about 40 bytes until the next flip. Test: after one flip, append two commits, call `applied` for both, and expect `Internal` from a flip below them. (b) `Known::step` keeps the highest ack.

**A-7c-B-F3** PRE-RELEASE (other; the gate's time; better soon). Add to `nucleus/v3/Cargo.toml`:
```toml
[profile.dev.package.nucleus-store]
opt-level = 1

[profile.dev.package."*"]
opt-level = 1
```
`"*"` is every dependency outside the workspace. Its card runs the whole gate before and after and compares the counts that the tests print, since the second table also touches the other crates' dependencies.
