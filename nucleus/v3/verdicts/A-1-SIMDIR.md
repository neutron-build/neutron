Card: A-1-SIMDIR
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch; it also gated A-7d-SPEC, whose creation design this card serves
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 1748f580a65e456b0a965b75030aa590c1e28266
Mutants: on a test machine, against `sim`, `sim_dirs`, `sim_env`, `sim_syncfail` and the six tests of `ckpt_wal` that the author's script names; both controls pass. The card's 17: all caught. The gate's own 8: 6 caught (G-DIR-IGNORES-LOSS, G-PREFIX-DIR-SPARED, G-RENAME-ONTO-DIR, G-RETAIN-SPARES-WAL, G-FAIL-UNRAISED, G-STOP-AS-INTERNAL); G-LIST-UNSORTED UNCAUGHT by the card's tests, caught by the gate's (A-1-SIMDIR-F2); G-LOST-DIRS-KEPT survives and is equivalent by reading (section 4)
Followups: A-1-SIMDIR-F1, A-1-SIMDIR-F2, A-1-SIMDIR-F3

## Verdict in brief
SimEnv now loses a directory as E-DURABLE says, with all it holds, and every state of names that a journal in order could leave occurs in it. Both follow-ups of A-7c-B are closed. I found no fault in the code. One state of real file systems is still never shown, an unsynced file length that lasts; it is older than this card (F1). Judged: 9b2d27c9..1748f580, one commit, 9 files, all in Touch. The card's sha256 is the one given.

## 1. Is the simulator as harsh as a file system?
The gate's own tests (`gate_dirs.rs`, on `mkdir`, create, rename, remove and `sync_dir` in the root and two directories):
- **A journal in order.** Model: a cut leaves the names after some prefix of the operations that holds the last directory sync. 96 random plans, 225 states, 700 seeds for each plan and loss mode: every state occurs under `DirLoss::Prefix`; under `Independent` too, where a plan with more than 6 unsynced operations was not required to show all. SimEnv shows more than that model, since each directory draws alone.
- **The contract.** 36,000 random lives with failed syncs, both modes, three levels of loss: 44,777 names that the syncs promise are there after the cut; with every loss drawn (`Independent`, nothing kept), no unpromised name is, nor anything in a directory that is not. 0 wrong.
- **Against the store's own crash disk** (`LogEnv`), nothing kept and everything kept: 12,000 comparisons; 530 differ, all in plans with an unsynced `set_len` and only with everything kept (below); no other difference.
- **Live answers**, with handles and locks held across renames and removes: 94,500 answers equal on SimEnv, MemEnv and StdEnv on a real directory.
- By reading: a file synced in an unsynced directory goes with it; a directory made again after a loss is empty; a rename is one operation, so a cut leaves the old name or the new one; a rename over a name in use is refused, as the contract says; a cut ends every lock.

**Never shown: an unsynced length that lasts.** After `set_len` and a power cut, the synced length is back in 500 of 500 seeds for a growth, and in 500 of 500 for a shrink, whatever is kept. ext4 and xfs may keep either. The base does the same.
- *A growth matters for A-7d.* S-STORE §4.5: "a crashed life may have grown the file". An open that took the count from the file's own length would pass every SimEnv crash test. So would one that mistakes a full-length segment of zeros for a short one. `LogEnv` does show both.
- *A shrink does not*: the store shortens no file.

## 2. The older tests
No assertion is lost. `sim_namespace_is_root_plus_one_level` keeps its cases, with a file one level too deep in place of a name that is now allowed. Three tests sync the root after `create_dir`; the queue of the root is then empty, so their old draws do not move, and no older crash test passes because its directory is gone. The other test environments read no directory state of SimEnv: RaceEnv, ModelEnv and LogEnv stand on MemEnv.

## 3. No new Env call
True against S-STORE §2.3 as merged: `create_dir`, `sync_dir("")`, `rename` inside the root, `list_dir("")`, `exists` and `lock_exclusive` on `creation.lock` are all it needs. Two creations at once are not modelled, as the card says; `t_store_lock` owes that.

## 4. The two follow-ups
- **A-7c-B-F1.** Every error of `next_ts` on the commit path now marks the store. No harmless error can arise there: S-STORE has the source run in the append section, after every check that can refuse without a timestamp, and it may neither wait nor call the writer. So nothing there restarts, and `StoreError` has no class for a cancel or a 40001. 53200 is fatal on the WAL path by §9.2, and 22023, 54000 and 55000 become XX000 by its "No logical failures". A stop keeps its own class. This rests on C-T0 keeping its refusals before the section.
- **A-7c-B-F2.** Both tests fail without what they test: FLIPPING-STAYS and KNOWN-LAST-ACK are caught, each by its own test.
- G-LOST-DIRS-KEPT (the set of directories with a failed sync outlives the cut) is equivalent: after a cut the view is the device's, so applying the later operations gives the view.

## 5. What was run
On a test machine, each job with vm-rc=0. Acceptance: nucleus-env whole; `sim_dirs` 8, `sim_env` 40, `sim_syncfail` 10, `ckpt_wal` 17; wasm32 of both crates. The scope line passes in the card's worktree. nucleus-store whole: in the official check only. The first run of the contract test failed through two faults of the test, not of SimEnv: it lost a file's identity when its sync failed, and it took `Prefix` to drop all at the lowest setting. The official check (`vm-gate`, base 9b2d27c9), one run, 19 minutes: GATE EXIT=0, every STEP EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), vm-rc=0.
**The doc links.** `cargo doc -D warnings --all-features` names the same three broken links on the base and on the tip: older than this card.

## Not measured
A real ext4 or xfs under a power cut: "may keep" above is from how they work, not a run. Two creations at once. Miri, sanitizers, execution on wasm32. The tree merged with the cards beside this one.

## Follow-ups
**A-1-SIMDIR-F1** PRE-RELEASE (nucleus-env; tests). `resolve_writes` in `sim/disk.rs` never keeps an unsynced `set_len`. Let a cut, and a failed sync, keep the length of a growth or a shrink by a draw of its own, under a switch that is off by default so that recorded seeds do not move. Test: over 500 seeds, both the old and the new length occur, and the kept part of a growth reads as zeros. Until then, A-7d's tests of a grown page file and of a full-length segment of zeros must use `LogEnv` or crafted files, not SimEnv.
**A-1-SIMDIR-F2** PRE-RELEASE (nucleus-env; tests). The contract has `list_dir` sorted bytewise, and the code does it, but without `names.sort()` for the root every test passes: in each, the files sort before the directories. Test: list a root with a file `z` and a directory `wal-1`.
**A-1-SIMDIR-F3** PRE-RELEASE (nucleus-env; words). Mend the three doc links: `E4Env::wal_names` (`disk.rs`), `Self::unwind_turn` and `Self::park` (`sched.rs`).
