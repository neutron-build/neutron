Card: A-4a-F-F3
Class: test
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: delegated review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3 (Claude session 129b5078-b5b2-4ead-bbf4-35f54cf3ca79); independent P gate; it wrote neither the card nor any commit of the branch
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: bcef34d81dd153903703464bb5b0fc1aa779db15
Mutants: run on test machines, only `t_alloc_restart_pool_floor`, 8 at once, each count-asserted and built before its runs, source restored after each | RESTART-KEEPS-EMPTY-MAPLEAF -> 60/60 red, the tracker's 6 MapLeaf pins | RESTART-FOR-NOTHING -> 60/60, uncharged | RESTART-AFTER-LOOK -> 60/60, uncharged | EMPTIED-TWICE -> 60/60, uncharged | own G1-PINS-FIRST-ONLY -> 200/200, uncharged (the old accounting: 80/200) | own G5-EMPTIED-ONE-BY-ONE -> 200/200, uncharged (old 200/200, by its bound) | own G6-EMPTIED-NOTHING-LOST -> 200/200, uncharged (old 200/200) | own G4-FIRST-NEEDLESS -> UNCAUGHT here as the card says, 200/200 green; caught by wb_unit, btree_create and btree_restart (7 tests) | own G2-NEED-ON-OTHERS-TAKING and G3-EMPTIED-ON-OTHERS-TAKING -> 200/200 green each, NO EVIDENCE: no sign that the fault ever fired in this fixture
Followups: none

## Verdict in brief

**MERGE.** The diagnosis is right: the store restarts only for causes §5.6 names, and the old accounting misread the log. The new accounting charges each further restart to one taking in the right window, and is stricter than the old one on every fault that I could make fire.

## Gate run

- fresh-gate.sh run on a test machine by vm-gate, 18:04:53 to 18:20:55 MST, with the scripts of the scaffold `6f9c89405cf512cb82ac2afc5b4317a988482f43` (its `scripts/` equal those of `7fbe6e6f`) and `--base 7fbe6e6f910e4f7af365af8830e153b50ecd4ba7`. My job in the laptop's queue never started and was stopped.
- `fresh-gate: commit bcef34d81dd153903703464bb5b0fc1aa779db15`; `fresh-gate: checks passed (5319 files hashed in 3.71 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 136 `test result:` lines: 1600 passed, 0 failed, 1 ignored.
- `GATE EXIT=0`, then `vm-rc=0`.
- Scope: one file, `tests/btree_floor.rs`. The scaffold has moved and changes `nucleus-store`: the merged tree `0579d0a2aab69521818f15f7e84ebbcb851211f7` (onto `6f9c8940`) merges clean, builds, and passes 400 of 400 runs of the test.

## 1. The diagnosis

- **Source.** `Pool::alloc_lpids` (`buf/lpids.rs`) plans, pins and `commit`s under one `FreesetGuard`. The guard's fields drop mutex first, then `FreesetUnlocked` fires. `write.rs` L7 fires `Allocated` only after the call has returned. So another insert can look, find its pins emptied and log its `Restart` first. The verdict `Restart` is reached in two ways only: a held MapLeaf has no candidate and there are fewer than `n` (L2), or a needed MapLeaf is not resident (L3). Both are §5.6's.
- **Red logs of my own.** I put the old accounting and the new one side by side on the same log: 1,600 runs, 23 red under the old, 0 under the new. 22 of the 23 leave one restart uncharged; 1 has all 8 charged against a bound of 7 (class B). I read four of the 23 logs in full, all of class A. In run 1148 I2 took 24, 26, 28, 30 between places 1736 and 1753, I1 looked between 1773 and 1774 and restarted at 1788 for `EmptiedMapLeaf(12)`, and I2's `Allocated` stands at 1946.
- **Class B** I checked on the author's log (`diagb1.log`, run 1468): I2's restarts for 12, 13 and 16 follow three separate takings, Z's 24, Z's 26 and I1's 32-38.
- **No restart without a cause that §5.6 names was found.**

## 2. The mend

- **The window** is a necessary condition of a real cause. `FreesetLocking` is logged before the lock and `FreesetUnlocked` after it, into one log under one mutex, so a taking that came between two looks always meets both inequalities. A true cause is therefore never refused.
- **Once each.** A taking is one hold of the lock, so the next look sees all of it, and its restart drops every pin it emptied. A second restart needs a second taking. The author's question: I agree, one taking cannot cost one insert two restarts.
- **Finite.** Each charged restart uses up a key, the one first `NeedMapLeaf`, or one unspent taking. A look or a taking that is missing from the log makes the test red, not green.
- **What the old test caught.** The new bound is numerically looser (takings, not rounds), so I aimed G5 at it: a store that works an emptied round off one MapLeaf a restart, with never more than `n` pins. The old test caught it by the bound only; the new one by the window. Unmodified assertions: the tracker, the pin limits, `R_MAP`, the budget, the trees and the leak check.
- **Repeats:** 400 of 400 green on the exact tip, and 1,600 of 1,600 with the two accountings side by side.

## 3. The needless first `NeedMapLeaf`

Not worth a follow-up. This test does not see it, before or after, but G4 (a first look always restarts, resident or not) turns red `lpid_table`, `lpid_held_scripts`, `lpid_fresh_run`, `pin_hook_kinds`, `create_makes_empty_leaf_root`, `create_restarts_for_no_frame` and `insert_restarts_for_no_frame`.

## Findings

DEFECT: none.

- NIT-1: a second or later `NeedMapLeaf` is charged to any taking in the window, not to one under the insert's pins, which is what §5.6 says. No run of 1,600 had a second one: every spare is alone under its MapLeaf, so a lost LPID always empties one. The branch is unused on a correct store here, and a needless one is excused only if an unspent taking lies in its window.

## Unmeasured

- Whether G2's and G3's fault is reachable in this fixture at all; they are counted as nothing.
- How far back the flake goes.
