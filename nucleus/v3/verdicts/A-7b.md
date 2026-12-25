Card: A-7b
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session f1d8160a-824a-49ed-9093-a33e01696c4a (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor any commit of the branch
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 6919725ee4a235f85e41f1bfea85ca97c0eeef84
Mutants: each on a pristine copy of the tip outside the worktree, anchors asserted unique. The card's 28, `free_set` only, all caught: BITMAP-OMITS-FREESET-PAGES, REPLICA-SLOT-FREE, TAIL-FREE -> row_i_free_exact, t_replica_region_persisted and five or six others each | INPLACE-EVICT -> row_i_free_exact, eviction_inside_the_free_set | INPLACE-STEP2, OLD-FREESET-KEPT, MAPLEAF-SLOT-KEPT, MAPINNER-SLOT-KEPT, SUPERSEDED-KEPT -> row_i_free_exact, t_replica_region_persisted | ENTRY-SLOT-KEPT, BITS-AFTER-RECORDS -> row_i_free_exact | OLD-PAGE-FROM-SOURCE -> free_set_failures_poison, row_i_free_exact, t_replica_region_persisted | OLD-PAGE-UNVERIFIED, FREESET-ERROR-CLIENT -> free_set_failures_poison | LPIDS-CURRENT, LPID-LEAF-SHIFTED -> free_set_grows_the_file, row_i_free_exact | SLOTS-CURRENT -> row_i_free_exact, free_set_grows_the_file and three others | SIZE-BEFORE-GROWTH -> free_set_grows_the_file, free_set_growth_crosses_a_leaf | ROOT-LEVEL-ONE -> shapes, free_set_grows_the_file | PARENT-STALE -> free_set_grows_the_file | FREESET-BEFORE-MAP, FREESET-TWICE -> free_set_order | READER-TRUSTS-TAIL, -RESERVED, -OWN-PAGES, -CHILDREN, -KIND, READER-SIZES-FIRST -> reader_refuses. Gate's own 20, `free_set` and the gate's judges: caught by `free_set` too: G1 SPARE-NOT-CLEARED, G2 FREED-LPID-MAPPED, G5 SUPERSEDED-UNSET, G15 OLD-IMAGE-REF-REREAD, G17 FAILED-PAGES-KEPT, G7 ANY-SLOT-IS-IMAGE -> row_i_free_exact and others | G6 LAST-INNER-UNWRITTEN, G16 SHORT-LOOP -> eight and more | G18 COVER-LATE -> free_set_grows_the_file, free_set_growth_crosses_a_leaf | G9 READER-NO-LENGTH, G11 READER-TAIL-UNCHECKED, G12 READER-LPID0 -> reader_refuses | survive and are harmless (section 7): G19 READER-SHORT-READ, G20 READER-NULL-NONZERO | UNCAUGHT by `free_set`: G4 COUNT-READ-AFTER-LOOP (the gate's directed test catches it), G3 WRITE-NO-MARK-CHECK, G13 NAMED-TWICE-ACCEPTED, G14 UNNAMED-DROP-ACCEPTED (all A-7b-F2) | G8 NEXT-LPID-AT-MAP, G10 READER-NO-MIN-SLOTS pass `free_set`; the gate's judges ran out of time on them; harmless by reading (section 7)
Followups: A-7b-F1, A-7b-F2, A-7b-F3

## Verdict in brief

Both bitmaps are exact in every image I built, and the reader gives back what was written and refuses what it should. I found no defect in this card's code. Three follow-ups. The first is a fault in merged code that the gate met on the way: the image-record list can overflow and stop a healthy store. It must be closed before real checkpoints (A-7c). The other two are missing tests and the reader's behaviour on two odd inputs.

## Gate run

`fresh-gate.sh` of scaffold 9169ad1f919eb03a84809229b74e0059dbf9f6ef, extracted by a shallow `--no-local` clone. `fresh-gate: commit 6919725e...`, `fresh-gate: base 9169ad1f919eb03a84809229b74e0059dbf9f6ef`, `fresh-gate: checks passed (5281 files hashed in 6.28 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 119 of 119 ok in 1317 s`. Every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Stderr held one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`. This covers what the implementer had not shown (the whole suite, `fs_harness` included).
The scaffold moved to 288067ce afterwards (card S-PHI). It changes two docs and a verdict only, no code; the run is not repeated on it.

## 1. Exactness

My judge has its own CRC, page decoder and walk of the raw file, and shares no code with the card's tests or with the engine's codecs.
- **Random runs:** 80 runs, 455 checkpoints, page sizes 4 to 64 KiB, fanouts 2, 3, 4, 7 and full, file growth in many, operations hooked between allocations. In each image the slot bitmap equals "not named by this image's map, its FreeSet pages, or the fixed and reserved slots", and the LPID bitmap equals "not mapped", both ways, bit by bit. Image `k−1` stayed whole, and no write reached a protected, fixed or reserved slot.
- **Two client threads** beside the checkpointer: 72 checkpoints, 5,790 operations, exact.
- One thing is held still: my judge keeps from step 6 the slots that a current entry still names. That is the known fault of S-STORE §4.4 "No current home is freed under its page", card A-7b-E's.

## 2. Order in the map phase

Right. The old image ref is read before it is set, the bits move after the write, and the old page's slot is protected by I-TWO-GEN until then, so nothing can reuse it before the read. A retry of the source choice does not change the image ref. The read holds no latch. BITS-AFTER-RECORDS, OLD-PAGE-FROM-SOURCE and my G15 show the order is tested.

## 3. Sizing

Right, and as S-STORE 7.33 now words it. The count that ends the loop is the allocator's, and it is the one written and answered. With growth placed between two allocations, and during the FreeSet writes, the images are exact at each page size tried. The second placement is not in the card's tests (G4, A-7b-F2).

## 4. Failures

429 injected faults (read, write, torn write, file growth, flipped byte, short read), placed at every call of the chosen checkpoints. Each came back in the right class, stopped the store, and was followed by no write; the last image and its free set stayed whole. The code checks the mark before each image write, but no test sees the check go (G3, A-7b-F2).

## 5. The reader

- **Agreement:** it gave back the exact image at every checkpoint above.
- **Damage:** 2,147 single changes with a repaired CRC: 1,706 refused with XX001, 441 accepted, each as the layout says. About 1,200 wrong refs and raw damages: all XX001. No panic.
- **Wrong counts:** `slot_count` 0 or `next_lpid` 0 gives `Invalid`, not XX001. A large `next_lpid` is bounded only by the file's length: 82,743,040 over a 10 MiB file allocated 10,355,736 bytes before the first page was checked. Both are A-7b-F3. A `next_lpid` that is too large but needs the same number of leaves is accepted (32,576 for 100). The reader cannot know better; the meta's CRC guards it.
- It cannot see a free bit over a slot that the map names. That is amcheck's.

## 6. The known leak

No different within a run: such a slot is still lost until the store is reopened. Better after it: the persisted bitmap marks the slot free, so an open that reads it gets the slot back.

## 7. Mutants and cost

The list is in the header. G13 and G14 remove ruling 3's two XX000 guards; a correct engine never reaches them, so only a unit test can. G8 (`next_lpid` read in the map phase's place) changes no bit, since image `k` maps no LPID allocated after the flip. G10 removes an early check whose cases later checks refuse. G19 accepts a short read, which the page's CRC check then refuses; G20 drops a check that `map::map_ref` has just made.
**Cost, tip against base on one scenario:** map-phase reads 11, 13, 23, 45, 63, 75, 81, 42 against 11, 12, 19, 29, 32, 37, 37, 29, with 51, 1, 8, 22, 36, 42, 45, 17 MapLeafs written: never more than one extra read each. MapLeafs and MapInners written are the same. Memory over base: 2 bits a slot and one page (4,264 bytes at 600 slots, 54,264 at 200,600). 3 to 7 FreeSet pages a checkpoint. As the card says.

## 8. Scope, Acceptance, A-4c, spec words

- **Scope:** 11 files, all in Touch only. No `unsafe`, unwrap, panic or TODO added to the source.
- **Acceptance:** 1, 4 and 7 are in the fresh gate; 2 (`9 passed`), 3 (all nine names, listed from a built test binary), 5 and 6 seen by hand: pass.
- **A-4c:** its three branches read as prefixes of `replay/v3-A-4c-C` (de2d945a). The trial merge with that one is clean, and `free_set`, `latch_mark`, `latch_scope`, `ck_map`, `ck_step2` and `ck_unit` pass on it (109 tests). They agree in meaning: this card's read of the old MapLeaf holds no latch, and its call of `with` takes A-4c's new argument unchanged.
- **W1 to W5:** sound as rules, and the code follows them. They are in S-STORE 7.33 and R-1-memory draft 4 now; I compared the layout, sizing and derivation texts with the code and found no conflict.
- `NIT: lib.rs still gives the tree directory and root table to "A-7b"; after the split they are A-7b-B's`

## For the later cards

- **A-7b-E:** the superseded set names image slots only, so step 6 may not run on it before that card's rule holds. Settling belongs before `step2_free` takes slots, as 7.33 says.
- **A-7c:** needs A-7b-E and A-7b-F1 first. It should swap the superseded bitmap with a pending generation, not pass a list to `release_step6`. `image_slot` is for tests only.
- **A-7d:** must build `FreeImage` from the opened image (used = not free, mapped = not free LPIDs, `pages` = `FreeSetImage::pages()`). No constructor for that exists, and `SlotInit::Given` takes lists of `u64`. Slots at or past `slot_count` in a longer file are free.

## Follow-ups

**A-7b-F1** (spec and code; before A-7c merges). *The image-record list can need more than `F` records, and then the store stops.* Merged code, not this card's; shown on its base b93190d9. S-STORE §5.7 (7.33 too) and R-1-memory allow "≤ F records, one per page whose epoch-`k` content was dirty at the flip". But a clean MapLeaf whose content epoch is `k` is copied too at its first change after the flip, and the claim of that copy appends a record. More than `F` such MapLeafs can pass through the pool while one checkpoint is pending. Seen with `F` = 18, one client thread and nothing dirty at the flip: the change of the 22nd MapLeaf gave `Internal("an append to the image-record list, which holds 18 records, all of its F ...")`, XX000. The run used the suite's stand-ins (`first_touch`, the stand-in flip), not the full write path. The spec must give a true bound, or say what a full list does other than stop the store. The scenario, `gate_list.rs`, should become a test.

**A-7b-F2** (tests only; before A-7c merges; A-7b-E, which edits these files, can take it). (a) The file grows during the FreeSet writes, after the sizing loop: mutant COUNT-READ-AFTER-LOOP. (b) The store is stopped between two image writes of step 2, and no further one is made: mutant WRITE-NO-MARK-CHECK, §15's PRE-WRITE-CHECK-MISSING on this path. (c) Unit tests of ruling 3's guards: mutants NAMED-TWICE-ACCEPTED and UNNAMED-DROP-ACCEPTED. The product is right in all three today.

**A-7b-F3** (before A-7d merges, which is the reader's first caller). (a) A `slot_count` or `next_lpid` of 0 read from a meta is damage: XX001, not `Invalid`; or A-7d must refuse it before the call. (b) `read_free_set` should check the root page before it allocates for the counts, or A-7d must state the file-length bound as accepted for the open's memory.

## Not run

A crash and reopen (no meta names these images before A-7c and A-7d); Miri, sanitizers, wasm32 execution; the full write path over F1's scenario; time costs, which mean nothing under this load; the gate on scaffold 288067ce.
