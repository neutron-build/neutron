Card: A-5-E
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-A-5-EC-gate (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: caf56a6715ef75f4af0b7c9b824d27c1516987d8
Mutants: FIRST-NAMED-UNCHECKED -> chain_compare_waits_for_no_tree_page, CHAIN-KIND-AFTER-LATCH -> chain_compare_waits_for_no_tree_page, COMPARE-FREED-UNCHECKED -> chain_compare_sees_a_page_freed_after_the_look + chain_damage_reads, KIND-UNCHECKED -> chain_damage_reads, ID-UNCHECKED -> chain_damage_reads, NO-EARLY-STOP -> chain_compare_stops_at_a_difference, IDENTICAL-UNCOMPARED -> chain_identical_and_different + 4 more, IDENTICAL-LEN-ONLY -> chain_identical_and_different + 4 more, IDENTICAL-UNDER-P -> t_chain_build_shape, LOOK-UNMARKED -> chain_compare_waits_for_no_tree_page, PART-UNMARKED -> chain_compare_sees_a_page_freed_after_the_look, G-REFS-UNCHECKED -> chain_reinsert_is_refused, G-LAST-PAGE-UNCOMPARED -> chain_compare_stops_at_a_difference + chain_identical_and_different, G-FIRST-BYTE-ONLY -> chain_identical_and_different, G-COMPARE-HOLDS-NOTHING -> chain_compare_sees_a_page_freed_after_the_look + chain_compare_waits_for_no_tree_page
Followups: none

Gated in one session with A-5-C, which builds on it. I found no fault. It can merge alone; A-5-C cannot merge without it.

## Gate run
fresh-gate.sh run on a test machine by vm-gate, **once for both cards**: commit 5058e75981ffb6223b02ce1e1df5fa20901fb398
(A-5-C's tip, which holds A-5-E's caf56a6715ef75f4af0b7c9b824d27c1516987d8), base 75f3827980ba78882190ffdccb6c2bee0cb263a7.
`run-tests: 139 of 139 ok in 788 s` test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest,
api-surface: each EXIT=0; enforcement-tests SKIPPED (no scripts/ or tools/ change); `GATE EXIT=0`, `vm-rc=0`.
A first start lost its connection during the tests and gave no result.
The gate did not run on this card's own tip; its acceptance lines did (below).

## Acceptance, on caf56a67
btree_chain_write 16 passed; btree_chain 5 passed; "named tests: 4 listed"; "one look"; "wasm32 build: ok"; "timing words:
none"; "scope: ok".

## Reviewed
- The compare holds the leaf alone, and one chain page at a time. Every error between a pin and the return is raised under
  that pin or ends in `fail_stop` with the leaf still held, so the mark comes before the first release.
- A chain page's kind is looked at before its latch is asked for. The pin keeps the frame, so look and latch mean one frame.
- Tag, provisional header and length are compared before the chain is read; the first difference ends the walk.
- A plain read walks as before: it holds nothing while it waits.

## Rows A-5-F1 and A-5-F2: closed, by A-5-D as the author says
Tested on A-5-C's tip, each call under a limit of 20 s, cold and warm:
- **F1** (a child with no map position: 0, 254<<56, u64::MAX; and the unmapped 254<<56 - 1 and 9999), left and right, page sizes
  4096, 8192 and 65536. get, seek_ge and pages answer XX001, check refuses, and none of them marks the store. insert, put (inline and chain),
  delete and delete_same answer XX001 and mark it so.
- **F2.** An inner page that names itself, and a pack's neighbour that the delete already holds: XX001, no hang. An inner
  page that names its parent or the root, where the writer had let that page go: the descent goes round to the height bound
  and answers 53200, which marks the store; no hang. That is §5.4's answer, not XX001.
- 200 random damaged trees (the A-5-D gate's judge, seeds 5000 to 5199): 0 wrong, no hang, no read that marked.

## Mutants
The author's 11 and 4 of mine (G-) on caf56a67, 60 s a binary: all caught by a failed assertion; none green, none hung. Without a mutant both
binaries pass.

## Not run
UNMEASURED: gate.sh on this tip alone; instruction counts; the race the spec leaves open (§5.3: a page freed and made
again as a tree page between the look and the latch).
