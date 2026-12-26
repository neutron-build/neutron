Card: A-4c-F1-F2
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude session 15b30d01-0b2b-449f-a6cf-a8e73df3fd1a (a review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3); it wrote neither the card nor its commits; independent P gate, risk tier R
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: eb7e633f3b2fb697f39bc29823b364824296caa4
Mutants: the card's 10 of 10 caught, each by its named test alone: LOAD-MARK-OUTSIDE -> t_poison_wakeup_race_load | SETTLED-MARK-OUTSIDE -> t_poison_wakeup_race_settled | UNHELD-MARK-OUTSIDE -> t_poison_wakeup_race_unheld | CELL-MARK-OUTSIDE -> t_poison_wakeup_race_map_latch | SLOT-HOOK-SILENT -> refused_calls_walk_once | LEAF-SPLIT-ANY-KIND, INNER-SPLIT-ANY-KIND -> splits_refuse_the_other_kind | WRITER-ROUTE-UNNAMED -> writers_name_the_damaged_page_they_route_through | IMAGE-REF-UNCHECKED, WALK-MISSES-CELLS -> broadcast_reaches_map_phase || this gate's: SETTLED-WALK-NO-MUTEX -> t_poison_wakeup_race_load, t_poison_wakeup_race_settled | CELL-WALK-NO-MUTEX -> t_poison_wakeup_race_map_latch | GAP-IN-WAIT -> t_poison_wakeup_race_load, t_poison_wakeup_race_settled, t_poison_wakeup_race_flip | GAP-IN-UNHELD -> t_poison_wakeup_race_unheld | LEAF-SPLIT-RESETS-FIRST -> splits_refuse_the_other_kind | ROUTE-NAMES-ROOT -> writers_name_the_damaged_page_they_route_through | UNHELD-WALK-NO-MUTEX -> UNCAUGHT, equivalent (NIT-1)
Followups: none

## Verdict in brief

The four races meet their waits for the right reason, and the stop before the wait hides nothing. The mend of `broadcast_reaches_map_phase` hides no lost wake: the old fixture's map phase was not asleep, it had ended. This verdict covers the rows A-4c-F1-F1 and SCALE-1-F1 too. The card stands on A-4c-F1 (c7942a44).

"TM" below: run on a test machine, output ending in `vm-rc=0`.

## 1. The four races

- **They reach the wait.** Main goes on only when every waiter has come to its hook, so a waiter that never gets there fails the test as a deadlock. In this gate's copy of the four forms (TM; map latch with 6 waiters; 1,000 PCT at depth 6 and 1,000 random each) 985 to 1,183 of 6,000 waits really parked, and 2,605 of 12,000 for the map latch; the rest met the mark first. Both sides of the race are run.
- **The stop hides nothing the wait can meet.** Each of the four waits takes its queue's mutex as its first act after the hook and tests the mark under it. Between the call's entry check and the hook a waiter only raises its own count, so a mark made there finds it in the same state as one made just after the hook. The same four forms without the stop, 2,000 executions each: clean (TM), with 111 to 1,951 parks.
- **A mark before the call** is held by `poison_checks_every_acquisition` (`fs_unit.rs`): it has `pin_page`, `reserve_with`, `wait_settled` and `latch_leaf_parent` on a marked store, each against a sound twin.
- **1,000 executions are enough.** At the lowest share the card measured, 6.6%, all 1,000 miss with a chance of about 1e-30. The first failure came at execution 1, 8, 8 and 31. The seeds are fixed, so a later change of the code moves the schedules, not the odds. The shares are the drafter's figures; this gate did not measure them again.

## 2. `set_slot_hook`

Right. On a pool without write-back the refusal marks the store, and `after_nothing` broadcasts it before the call returns. With write-back the answer is `Ok` and nothing is broadcast, a marked store included. `test-hooks` only; its callers in three test files are unchanged.

## 3. The two refusals

- `splits_refuse_the_other_kind`: the three splits by their own text, both pages compared whole, at every page size, empty and with four cells. It also catches a split that writes before it refuses.
- `writers_name_the_damaged_page_they_route_through`: insert and delete, the root and an inner page. It also catches an error that names the root instead of the damaged page.

## 4. The mend of `broadcast_reaches_map_phase`

Pass 274 went red on it. Seen by this gate on 5244a8e7, on 035fc259 and on the merged tree with 2abfa25b: a deadlock at execution 0 in which **only the main thread is blocked**. A lost wake would leave the map phase's thread blocked too, as both mutants of this test do.

On the tree of section 5 (TM):

- **The old fixture, nobody stopping the phase:** 1,000 of 1,000 executions end `Ok` on an unmarked store. The phase reads MapLeaf 1 from its slot in each, passes neither point where the test stopped it, and never parks. So the author's cause holds: since A-7b-F1 a clean MapLeaf is not copied.
- **The old fixture, stopped where the phase now goes** (`MapSourceSlot`), main holding the MapInner's latch: the phase parks there and the mark's broadcast wakes it, 1,000 of 1,000. With the mark racing the park, 1,000 more are clean, for the clean MapLeaf and for the new fixture alike.
- **The new fixture still tests the wait:** WALK-MISSES-CELLS and IMAGE-REF-UNCHECKED are each caught at execution 0 by this test alone, on the tip and on the merged tree.

## 5. The merge

654fd6cd1bb24a9636107df978d580f43b521c31 (pass 275), 035fc2599e0ae8ae15a6c3b0df5312748158b7fb (scaffold, A-4c-F1, SCALE-3A) and the tip merge without a conflict, tree `549974a7a75eb00006e516b83ed31faf5332f53a`. TM: the whole of nucleus-store, 66 binaries, 714 passed, 0 failed; 2 doc tests.

## 6. Acceptance

- Lines 1 to 4: the counts asked for, 26, 14, 17 and 6 passed, 0 failed, as line 5's control on 2abfa25b (TM); `poison_reach` 14 again on the tip.
- Line 5: rows 1 to 8 on 2abfa25b, rows 5, 9 and 10 on the tip (TM), every control passed. The second commit changes `poison_reach.rs` alone.
- Line 6: clippy and fmt by the official check. Line 7: `scope: ok`, on the laptop, on the tip.
- Line 8, fresh-gate.sh run on a test machine by vm-gate:

      fresh-gate: commit eb7e633f3b2fb697f39bc29823b364824296caa4
      fresh-gate: base c7942a44934c0f712e8edc4532c92c513fd9f74b
      fresh-gate: checks passed (5310 files hashed in 1.40 s)
      fresh-gate: 2 file(s) matched through their eol conversion
      STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
      GATE EXIT=0
      vm-rc=0

  Every other STEP line has EXIT=0.

## 7. Notes, no card

- NIT-1: UNHELD-WALK-NO-MUTEX (the broadcast wakes the unpin queue without the table's mutex) passes. It is equivalent while `broadcast` wakes the load queue just before it, under that same mutex: a waiter that tested before the mark is asleep by then. Whoever reorders the walk or gives the two queues their own mutexes (SCALE-2A, SCALE-2B) must keep each queue's own mutex.
- NIT-2: the map phase's wait on its slot path has no test of its own in the tree. It is the same function as the wait tested here, and this gate's probe found it sound.

## Not run

- Line 5 whole on the tip, and rows 1 to 8 on the merged tree.
- This gate's own mutants on the merged tree; they ran on 2abfa25b against the race tests or the one test of their row, not the whole crate.
- clippy, fmt, wasm32 and the official check on the merged tree.
- One probe of this gate failed first on its own set-up (the model checker refuses a run in which one thread alone can move); it was given a second thread and run again.
