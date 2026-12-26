Card: A-7d-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch; it also gated A-7d-SPEC, the text this card follows, and A-1-SIMDIR, its base
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: bcbcd21079e2309930f853758d915bec854161d5
Mutants: on a test machine, each against the test file the card names; the four controls pass. The card's 24: all caught. The gate's own 11: 10 caught (G-SYNC-SWALLOWED, G-DIR-SYNC-SWALLOWED, G-RENAME-UNDER-LOOK, G-PAGE-UNLOCKED, G-LOCK-SHARED, G-ONE-DRAW, G-SEGMENT-UNSYNCED, G-SEGMENT-LEN-UNSYNCED, G-DIR-AFTER-NAME-LOOK, GCW-BOTH); G-LOCK-RACE UNCAUGHT by the card's tests, caught by the gate's process test (A-7d-B-F1). GCW-BOUND-SKIP survives, masked as the card says (A-7d-B-F2)
Followups: A-7d-B-F1, A-7d-B-F2

## Verdict in brief
The creation does what S-STORE §2.3 says, step by step. I found no schedule in which a creation damages, takes over or hides a store or another creation's files, none in which a returned store is lost, and none after which the next creation is blocked. No legal store is refused by the new bounds. Judged: 1748f580..bcbcd210, one commit, 30 files, all in Touch. The card's sha256 begins 42143e5c, as given.

## 1. Can a creation harm another, or a store?
The gate's own tests, with a judge that reads the bytes itself: page 0, the four meta places, the map's root, its leaf, the directory's root and the free set's root of every meta, each by its own CRC32C; segment 0 by the name that page 0's id gives. The author's judge ran after it, for the free set and the WAL.
- **Fault, cut, creation, fault or cut, creation** (`LogEnv`). Each call of the first fails or none does; it is cut after every call, with every loss of one unsynced call, torn writes included: 62 different disks, 22 with a store. A second creation on each, failed and cut in the same way: 2,358 disks. Every page file under its name was whole, and everything the first one left was byte-identical. A third creation on 779 of them, a sample: 294 found the store and said so; 485 made one, which kept an acked commit through every loss. 0 wrong. Random values start again on each disk, so the later creations met the earlier ones' names.
- **Two failures in one process, no cut between.** All 41 x 41 pairs of failed calls: 12,587 cuts right after, 0 wrong. A third creation after each pair: 809 found a store, 872 made one and kept an acked commit through every loss.
- **Lives on `SimEnv`.** 9,000 runs of five lives, one to three creations at once under random schedules, failing syncs, lives killed at random points (1,507) and 26,851 power cuts, in both loss modes. 7,601 creations returned: never two for one directory, and each store was there after every later life. What a power cut left was byte-identical ever after, directories included. The last creation of each run succeeded or found a whole store.
- **Real processes and files** (`StdEnv`, a temporary directory of the gate's own on the test machine). Four operating-system processes create in one directory at once, released together, and in most turns all four are killed with SIGKILL within 14 ms: 481 directories, 1,315 such kills, 473 stores returned, 3,009 answers 55006, 1,194 that the store exists, no other answer. 14 times a kill left a whole store at meta 0; 977 unfinished files stayed and blocked nothing. A living store was locked, and a creation beside it was refused. A process kill loses no unsynced data, so this judges the locks and names, not the syncs.

By reading: the creation lock is taken before the look at the name and kept over the rename and its sync; nothing else in `src/` syncs the store's directory; the page file's lock is taken on the handle the pool keeps, before the first write.

## 2. What the caller learns
**Ok** means the store, at meta 1, survives any cut (above). **After an error** a store may exist or not. The doc of `create` says so, and that a page file under its name is whole: both are true in every state above. The error itself does not say which; the next creation does, with `AlreadyExists`. §2.3 asks for no more.

## 3. The bounds of `check_meta`
Both are §2.2's words, and no checkpoint can write a meta past them.
- **`ckpt_id` at most 2^32 - 2.** On stores whose ids were moved up, six runs of 1 to 7 checkpoints reached 0xFFFFFFFE. Each image opened with the one before it. The next checkpoint failed with XX000 and wrote nothing, and the store still opened. That a read-write open answers 54000 there is B2's.
- **`gc_w` at most `T`.** 540 checkpoints over 180 opens, `gc_w` anywhere up to `T` and 361 times equal to it: every meta and the one before it opened. One above `T` was refused at the write with XX000, each of 60 times, and the disk still opened at the old meta. An older image has its own `T` and `gc_w` from its own flip, and §10.5's argument holds for each flip alone.

## 4. What is gone
- **`boot_checkpoint`.** Right: §10.5, §13 step 4 and I-GCW make the violation XX000 at a boot checkpoint too, and BOOT-GCW-AS-INVARIANT left the spec with draft 7.36. `gc_w_is_recorded` keeps its case with the new class.
- **`creation_uuid`.** No test rested on a chosen id but by its value.
- **Tests that lost their object.** Two cases of `tests/meta.rs` used ids that can no longer decode: the epoch as the low 32 bits of a larger id, and `k + 1` at the top of u64. The mutants that the second was written for (G-MISPLACED-WRAPPING-ADD, G-MISPLACED-PLAIN-ADD) are equivalent now, since `k + 1` is at most 2^32 - 1. Both cases stay, turned round.
- **GCW-BOUND-SKIP** is masked, since step 4 also decodes the block it wrote: alone it survives, with GCW-DOMAIN-SKIP it is caught. §10.5 and §15.1 still have A-7c judge it alone, so S-STORE needs a line (A-7d-B-F2).

## 5. 55006
Yes: the error table, §2.3 and §14.1 all say so, for the creation lock and for the page file's. The class marks no store, and nothing on the WAL path takes a lock.

## 6. The older tests
No assertion is lost. The new numbers are shifts by one, since a creation now ends at meta 1. `Known` asks more: a page file under its name must open during a creation. `creation_refuses` asks for no write where it asked for no call, as the lock now comes first. The counts of renames look at segments alone. The WAL tests differ by `WalDir::PLAIN`, which only `test-hooks` has.
**A-7d-A-F1 is closed**: its two tests are in `open_image`, and FREE-NOT-MASKED and LEN-ERROR-DROPPED are each caught by its own.

## 7. The cut to A-7d-B2
Clean. Nothing here needs an open: a store under its name is judged from its bytes. One state waits for B2, a store whose creation ended between the rename and its sync, and nobody was told of it. Until B2 no code opens a store, so none can be used before its name is made again.

## 8. What was run
On test machines, each job with vm-rc=0. `create` 9, `open_image` 13 and `meta` 11 passed; nothing is left of `boot_checkpoint` and `WAL_DIR`; wasm32 and the build without `test-hooks`: ok; the scope line passes in the card's worktree. nucleus-store and nucleus-env whole: in the official check only. The first run of the gate's chain test failed by an index error of the test itself, before it judged anything; the run above is the corrected one. The official check (fresh-gate.sh run on a test machine by vm-gate, base 1748f580) ran twice. The first gave NO RESULT (97) before it built anything: its 12 GB swap file had left under 20 GB of disk. The second, 14 minutes: GATE EXIT=0, every STEP EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), vm-rc=0.

## Not measured
A real power cut under ext4 or xfs. The browser's rename of an open file. The tree merged with the cards beside this one. The older cards' own mutants on this commit. Miri, sanitizers, execution on wasm32. The time of a creation.

## Follow-ups
**A-7d-B-F1** PRE-RELEASE (nucleus-store; tests). In `creation_lock`, two creations in an empty directory can both find no `creation.lock`; the slower one's `CreateNew` then meets the other's file, and it must open that. Without this arm (G-LOCK-RACE) it answers 58030 for `creation.lock` instead of 55006, and every test passes, since `another_one_at_each_call` accepts any 58030 where the other one makes the store. Test: there, ask for `AlreadyExists` of `pages`. With real processes the mutant showed at once (407 wrong answers in 756 directories).
**A-7d-B-F2** PRE-RELEASE (S-STORE; the SPEC-R1 the card asks for). §10.5, I-GCW and §15.1's A-7c row: GCW-BOUND-SKIP is caught only together with GCW-DOMAIN-SKIP, since step 4's check that each copy is well-formed holds `gc_w <= T` too.
