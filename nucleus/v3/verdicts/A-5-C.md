Card: A-5-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-A-5-EC-gate (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 5058e75981ffb6223b02ce1e1df5fa20901fb398
Mutants: FREE-LEN-FORGIVEN -> chain_free_refuses_a_wrong_length, REPLACED-IS-GC -> chain_replace_is_no_gc_mutation, FIRST-NAMED-UNCHECKED -> chain_compare_waits_for_no_tree_page + chain_free_waits_for_no_tree_page, DELETE-MAPLEAF-KEPT -> t_replace_free_shape, REPLACE-FREE-UNDER-P -> t_replace_free_shape, DELETE-FREE-UNDER-P -> t_replace_free_shape, CHAIN-KIND-AFTER-LATCH -> chain_compare_waits_for_no_tree_page + chain_free_waits_for_no_tree_page (another test then hangs), FREE-FREED-UNCHECKED -> chain_free_sees_a_page_freed_after_the_look, FREE-RELEASES-FIRST -> chain_free_sees_a_page_freed_after_the_look, FREE-NO-COPY -> chain_after_flip_images, CHAIN-FREE-NO-COPY -> chain_after_flip_images, CHAIN-NOT-FREED -> chain_after_flip_images + more, DELETE-CHAIN-LEFT -> chain_after_flip_images + more, FREE-FIRST-ONLY -> chain_after_flip_images + more, FREE-INDEX-ZERO -> chain_after_flip_images + more, FREE-MAPS-KEPT -> t_replace_free_shape, SAME-UNCHECKED -> chain_put_and_delete_forms, SAME-ABSENT-INSERTS -> chain_put_and_delete_forms, DELETE-SAME-UNCHECKED -> chain_put_and_delete_forms, G-GONE-NOT-COUNTED -> chain_after_flip_images + more, G-MARKS-NO-GONE -> chain_replace_is_no_gc_mutation + t_replace_free_shape, G-GCW-NEVER -> gc_w_is_recorded, G-REFS-UNCHECKED -> chain_reinsert_is_refused, G-SPLIT-KEEPS-CHAIN -> t_replace_free_shape, G-INLINE-KEEPS-CHAIN -> chain_after_flip_images + more, G-ALLOC-PINS-KEPT -> chain_split_keeps_the_left_leaf + 2 more, G-RESERVED-KEPT -> chain_waits_for_a_frame, G-FREE-BEFORE-REMOVE -> chain_free_waits_for_no_tree_page + chain_waits_for_a_frame, G-FREE-ALL-BUT-LAST -> chain_after_flip_images + more, G-LPID-KEPT -> chain_after_flip_images + more, G-NOT-MARKED-FREED -> chain_after_flip_images + more, G-SUPERSEDE-TWICE -> chain_put_and_delete_many + 2 more, G-SAME-IGNORES-FIRST -> UNCAUGHT (A-5-C-F1), G-NO-SUPERSEDE -> UNCAUGHT (A-5-C-F1), G-COLD-KEPT -> UNCAUGHT (equivalent, by reading)
Followups: A-5-C-F1, A-5-C-F2

Gated in one session with A-5-E, on which it builds. I found no fault in the code; both follow-ups can wait. It cannot
merge without A-5-E.

## Gate run
fresh-gate.sh run on a test machine by vm-gate, **once for both cards**: commit 5058e75981ffb6223b02ce1e1df5fa20901fb398
(A-5-C's tip, which holds A-5-E's caf56a6715ef75f4af0b7c9b824d27c1516987d8), base 75f3827980ba78882190ffdccb6c2bee0cb263a7.
`run-tests: 139 of 139 ok in 788 s` test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest,
api-surface: each EXIT=0; enforcement-tests SKIPPED (no scripts/ or tools/ change); `GATE EXIT=0`, `vm-rc=0`.
A first start lost its connection during the tests and gave no result.

## Acceptance, on 5058e759
btree_chain_write 24 passed; btree_chain_harness 4 passed; "named tests: 11 listed"; "image rows: 7"; "wasm32 build: ok";
"timing words: none; departure clause: gone"; "scope: ok".

## Reviewed
- **Freed too early, twice or never.** The cell's change and the chain's free lie in one hold of the gate, and every restart
  comes before the first mutation, so an image holds both or neither. An error after the first mutation marks the
  store. `next` is read before the page is freed. A page that is already free is refused, by the look or under the latch.
- **Damage met by the free, `len` included:** XX001 after the cell's removal, with the chain page and the leaf still held at
  the mark. Pages before the damage are freed only in the memory of a store that is marked, so no image takes them.
- **Older readers.** A page that an image needs is copied before it changes; a reader's snapshot is the caller's duty (C1).
- **`raise_gc_w`** runs only for the prune's own marks, before the replaced slot joins them.
- **The MapLeaf pin** of the leaf may go before the free: the leaf is dirty, and that keeps its MapLeaf (§4.1). The free
  holds one MapLeaf at a time. A free into a pool of 34 frames ends for chains of 40 and 200 pages.
- **Pass 276's pool changes** (A-4c-F1, SCALE-3A): neither card touches `src/buf`; the walk's errors go to `fail_stop`.

## My tests, on 5058e759 (not committed: ~/.cache/nv3-review/A-5-EC-gate/)
- 320 random histories of 160 steps against a model: insert, put over Any and Same, delete, delete_same, prune, eviction, and
  a flip whose checkpoint ends some steps later. Entries, chain data, every image and the LPID leak check agree.
- Chains of 40 and 200 pages, warm and cold at the flip, deleted, replaced (same length, shorter, longer, inline) and
  compared: images 1 and 2 are right and nothing leaks.
- Page sizes 8192, 16384 and 65536: 250 steps each (no image is read there). Three writers beside a checkpointing thread: 6 runs.
- File slots: a deleted or replaced chain of 20 pages gives its 20 slots back at once with no flip between, and keeps them
  for the image after a flip.
- Rows A-5-F1 and A-5-F2 are closed: see verdicts/A-5-E.md.

## Follow-ups
**A-5-C-F1** (PRE-RELEASE; tests and doc). Two properties hold and no committed test of the crate pins them.
(a) G-NO-SUPERSEDE: without F4 (`pool.supersede`) in `free::page`, each freed page's home slot stays in use for ever.
All of nucleus-store's tests stay green, tree pages included; the gap is older than this card. A test should count the slots in use.
(b) G-SAME-IGNORES-FIRST: `Over::Same` and `delete_same` that ignore the first LPID pass every test of
btree_chain_write; only my model caught it. And the docs should say what `was` does not prove: after a replace by a chain of the same length the
first LPID is used again, so the reference of tags 4 and 8 (same header) is byte-identical although the data differ, and an old
`was` matches. Shown by test. No use in C-T0 §2.4 or S-STORE §10.4 is hurt: a settler acts once the owner has
ended, and an older version is identified by its key. A new caller could be.
**A-5-C-F2** (PRE-RELEASE, to decide in A-7d; the author's open point). S-STORE §14 "Chunk supersede" says an op that inserts
the identical entry is a no-op; `put` over Any rebuilds an identical chain. The tree's content is the same; the work and the LPIDs are not.

## Mutants
The author's 19 and 16 of mine (G-) on 5058e759, 60 s a binary. The author's are all caught by a failed assertion.
G-GCW-NEVER, G-COLD-KEPT and G-NO-SUPERSEDE were run against all of nucleus-store's tests but btree_harness;
G-NO-SUPERSEDE against that too. G-COLD-KEPT is equivalent: the descent has dropped the cold pin once it holds the leaf.

## Not run
UNMEASURED: instruction counts (A-5-M); images at page sizes other than 4096; a damaged link into another chain's page with the
same index and a fitting length, which no local check can see (§5.3 leaves it open).
