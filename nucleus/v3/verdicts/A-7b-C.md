Card: A-7b-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-A-7b-C-gate (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: d5e9c4dcce3eee1e61907daedc2bf098b55e77a2
Mutants: DROP-GCW-AT-WALK -> a_drop_again_changes_nothing + t_drop_restart_floor, MARK-TABLE-ONLY -> 8 of drop_tree + 6 of drop_race + every_cut_goes_on, DROP-UNLINK-SPLIT -> t_drop_images + 5 of drop_tree + a_drop_beside_a_checkpoint, DROP-ENTRY-SPLIT -> t_drop_images + 5 of drop_tree + a_drop_beside_a_checkpoint, DROP-EMPTY-PARENT-KEPT -> t_drop_model + 4 of drop_tree, DROP-WRONG-CELL -> t_drop_model + 4 of drop_tree + 5 of drop_race + every_cut_goes_on, DROP-UNLINK-MAPLEAF-UNPINNED -> a_cold_walk_restarts_before_it_changes, DROP-LAST-MAPLEAF-UNPINNED -> a_cold_walk_restarts_before_it_changes, DROP-FREE-BEFORE-REMOVE -> t_drop_model + 4 of drop_tree, ROOT-UNPUBLISH-LATE -> t_root_name_reuse + 5 of drop_tree + a_dropping_name + two_drops, DROP-SECOND-WALK -> one_walk_per_tree + two_drops, DROP-CLAIM-KEPT -> one_walk_per_tree + 5 of drop_tree + 5 of drop_race, HEIGHT-SKIP-SILENT -> t_height_bound_background, DIR-LATCH-ON-READ -> t_dir_root_no_stall, ROOT-PIN-MAP-FIRST -> 7 of root_names + t_height_bound_background + 2 of drop_race, ROOT-NAME-UNVALIDATED-W -> 3 of root_names + 3 of drop_race, G-UNLINK-RELEASES-THIN -> t_drop_model + 4 of drop_tree, G-MARK-DIR-ONLY -> 10 of drop_tree + 6 of drop_race + every_cut_goes_on + 3 of root_names, G-UNCLAIM-ALWAYS -> a_dropping_name + two_drops, G-CHAIN-FIRST-ENTRY -> a_chain_stops_the_walk, G-CLAIM-LIVE -> one_walk_per_tree + every_cut_goes_on, G-PIN-FIRST-MAPLEAF -> a_cold_walk_restarts_before_it_changes, G-SPLIT-GATE-AT-END -> 7 of drop_tree + 6 of drop_race + every_cut_goes_on, G-ALONE-KEEPS-PATH -> UNCAUGHT (by the committed tests; my gate_deep_directory catches it; A-7b-C-F1), G-COLD-DEPTH -> UNCAUGHT (costs restarts only; A-7b-C-F1)
Followups: A-7b-C-F1, A-7b-C-F2

I found no fault in the code. The follow-ups are two gaps in the tests.

## Gate run
fresh-gate.sh run on a test machine by vm-gate: commit d5e9c4dcce3eee1e61907daedc2bf098b55e77a2, base
f9a022ee46eebb5e8aebf0cd7bbb02791296e5ea. `run-tests: 170 of 170 ok in 1449 s`, doc tests among them; test, clippy, fmt, deny, wasm32, relbuild,
core-paths-selftest, api-surface-selftest, api-surface: each EXIT=0; enforcement-tests SKIPPED (no scripts/ or tools/ change);
`GATE EXIT=0`, `vm-rc=0`. So the whole crate, the doc tests and wasm32 have now run on the tip.
Acceptance lines without cargo, on the tip: "timing words: none", "scope: ok". The lines that count tests I did not run as lines of their own.
`git range-diff` shows that the replay changed the one comment in `lib.rs`.

## Pages: none freed twice, lost or reused too early
- **The left edge is enough.** Every operation that validated the root while it was `live` holds a latch on a page of the tree until it has
  the next one, and the step latches each page exclusively before it frees it. A thread that holds no latch, in a restart for a cold page
  or between two operations, names the root anew and gets `Gone`. A pack or a cascade does too. A thread below another child keeps its page:
  only a later step reaches it, and waits.
- **The last step cannot meet a grown tree.** The step before it held every page of the tree exclusively, so nobody was left in it.
- **The mark** takes the directory leaf alone. A writer that is ahead of it may still change the tree, inside its own latches.

## My tests, on this tip (not committed: ~/.cache/nv3-review/A-7b-C-gate/)
- **Random histories**, one thread, 2,440 seeds, map fanouts 2, 4 and 9, trees of one to five levels with thin pages and empty leaves, at the least pool for
  four callers. Creates, marks, second marks, steps, writes, evictions of pages and of MapLeafs, and the phases of a checkpoint, between the operations and inside
  their restarts (about 161,000 restarts). Judged: the pages in use are those reached; each freed page is the tree's own and goes once; what is left of a tree is its right end; other
  trees equal a model; `gc_w` equals the model's; each of about 36,800 images equals the store at its flip and maps nothing more. 0 wrong.
- **Real threads under the real checkpointer**, 100 runs: two droppers over ten trees, three threads that read, write and sweep them, one that makes, fills and
  drops trees, at the least pool. Then each run is cut at random disk calls, the unsynced writes lost and kept: 8,102 crash states. Both images an open may
  use are whole, and about 20,000 walks went on to `Done`. 0 wrong.
- **The harness**, 2 x 1,000 PCT executions: two droppers, a create with splits and a drop of its own, a writer, a sweep, a flip with its image; once with
  every page and MapLeaf cold. 0 wrong.
- **A directory of several leaves** (460 trees, dropped in random order, warm and at the least pool): its own pages stay as they are.
- **Damage**: a parent that names one child twice, page 0, itself, a freed page, a chain's page, and a child with a flipped bit: XX001 and the mark, and no page freed by that step.
  A failed read of a page the step needs: 13 steps failed, none freed a page, and the claim was free again.

One threaded run failed at first, by my test's fault: a finished sweep token answers `Done` for a tree that is gone, as `LiveTree::sweep_step` says.

## The other questions
- **Mark and claim.** `gc_w` rises before the first mutation, under the gate. A second mark, a second walk, a create of the same id and a walk that is given up behave as the card says.
- **Skipped and Chained** change nothing, and `Walked` is must-use. A chain in a later leaf is met only after the leaves before it are freed: the tree is then `dropping` with the rest, as the card says.
- **Pins.** The last step holds one directory leaf and at most H pages, with one MapLeaf each: within §5.4's terms.
- **Gate.** It is held for one attempt, never between steps.
- **Shared code.** `latch_after` got a text, `remove` a visibility, `descend` two policies that only the drop uses, `entry` the slot. Other operations do as before.
- **Test support.** `take_down` is stricter, being the real drop. The judge's old modes are unchanged. The tracker lets a tree's page follow a directory page only where a test names the
  directory, which `root_race` and `cold_race` do; there it no longer sees an ordinary operation that holds one. `t_dir_root_no_stall` sees that (DIR-LATCH-ON-READ).
- **W6: no cycle.** A page's loader holds no latch while it waits for the MapLeaf. The MapLeaf's load reads its parent, which is always resident, and takes its frame without waiting for another
  thread's call. If it ends for a flip, it wakes the waiter.

## Measurement (not a condition)
A test machine, optimized test build, a file in memory, one thread, 4,096-byte pages, all pages of the tree dirty or just written out. 1,000 leaves in frames: 3.6 ms, longest hold of the gate 14.5 us.
4,000 leaves in frames: 4.5 ms per 1,000, longest 52 us (median 4.1). 4,000 leaves, cold, 300 frames: 16.9 ms per 1,000, longest 44 us. No device time is in it.

## Follow-ups
**A-7b-C-F1** (PRE-RELEASE; best with A-7b-D, which changes this file). No committed test drops a tree whose entry lies under a directory of two levels. If `Safe::Alone` kept its ancestors, the
mark and the last step would change the wrong page, and all committed tests pass. Add such a drop, warm and at the least pool, where the depth of the cold pin (`above + level`) counts too.
**A-7b-C-F2** (PRE-RELEASE; after A-7b-C-TRACKER). `t_drop_race_cold` keeps the MapLeafs resident, so no committed race has a walk, or an operation beside it, restart for a
cold MapLeaf. Evict them there once the tracker allows the wait. My harness runs and threads had them cold and found nothing.

## Mutants
16 of the card's 32 edits, unchanged from the author's `mut.py`, and 9 of mine (G-), against `drop_tree`, `drop_race`, `drop_crash`, `root_names` and my tests.
The unchanged tree passes all of them. DROP-CLAIM-KEPT also ended `drop_crash` by my memory cap, which I do not count.

## NIT
- If the directory itself were taller than the bound, the last step would answer `Skipped` with the tree's id and the directory's depth. Nothing changes then either.
- `pack.rs`, the doc of `latch_after`: one line was left unwrapped.

## Not run
UNMEASURED: the other 16 mutants on this tip; page sizes other than 4,096; time on a real device; an open with replay (A-7d-G); failing writes, apart from the checkpointer's cuts.
