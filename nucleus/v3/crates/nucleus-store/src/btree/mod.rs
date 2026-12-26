//! The B+tree on `buf` (S-STORE §6; cards A-4a-B and A-4a-C, row A-4a's
//! second and third cards): the handle over a write-back pool, the operation
//! context of a gated operation and its restarts, the reader's descent, §5.6's
//! allocation arm with the `create` that uses it, the writer's descent and
//! leaf step with its split plan and `insert`, and `check`. Card A-4a-D
//! retired the seed's `tree` and `pool`; the crate root re-exports this
//! module's `BTree`, `Inserted` and `TreeStats`.
//!
//! The tree adds no synchronisation of its own (Limit 1): every latch, pin,
//! gate hold and wait it reaches is one of `buf`'s, each with the poison mark
//! in its predicate and reached by the broadcast (card A-3c-B), so the tree
//! runs under the interleaving harness wherever the pool does (S-STORE §15).
//!
//! # Invariants owned here
//!
//! Each names the tests that pin it and the mutants they kill. Tests are in
//! `tests/btree_read.rs`, `tests/btree_check.rs`, `tests/btree_create.rs`,
//! `tests/btree_split.rs`, `tests/btree_model.rs`, `tests/btree_spec.rs`,
//! `tests/btree_prune.rs` (card A-4a-D), `tests/btree_restart.rs`,
//! `tests/btree_edges.rs`, `tests/btree_race.rs`, `tests/btree_floor.rs`,
//! `tests/btree_harness.rs`, `tests/btree_delete.rs` (card A-4b),
//! `tests/btree_space.rs` (card A-4b-B), `tests/btree_chain.rs` (card A-5),
//! `tests/btree_chain_write.rs` and `tests/btree_chain_harness.rs` (card
//! A-5-B).
//!
//! - **I-TREE's read side** (§6.1: "Every key below child `i` lies in
//!   `[sep(i−1), sep(i))`"; "Leaves hold entries with strictly ascending
//!   keys"), through [`BTree::check`] (`check.rs`), which ports the seed's
//!   `check` as cards X-0-F3 and X-0-F3-F1 tightened it and adds that every
//!   page is read through the pool, is a Leaf or an Inner page named by its
//!   own LPID, and holds entries that decode. Tests
//!   `check_accepts_a_valid_three_level_tree`,
//!   `check_rejects_key_below_leftmost_subtree_bound`,
//!   `check_rejects_separator_outside_inherited_bounds`,
//!   `check_rejects_separator_below_inherited_bound`,
//!   `check_rejects_key_below_previous_separator_in_inner_page`,
//!   `check_rejects_undecodable_entry`, `check_rejects_reserved_tag`,
//!   `check_rejects_wrong_kind_or_id`; and, from card A-4a-B's rework, one
//!   test for each rule that had none that sees it reject:
//!   `check_rejects_leaf_keys_out_of_order`, `check_rejects_equal_leaf_keys`,
//!   `check_rejects_separators_out_of_order`, `check_rejects_page_reached_twice`,
//!   `check_rejects_leaves_at_two_depths`, `check_rejects_inner_child_lpid_zero`
//!   (card A-4b, Work 3: an inner page with no cell is legal, §6.3 and
//!   §6.5), `check_rejects_overlapping_cells`,
//!   `check_rejects_key_at_or_above_leaf_bound`,
//!   `check_rejects_key_above_rightmost_inherited_bound`; mutants
//!   CHILD0-LO-NONE, SEP-HI-UNCHECKED, G-SEP-LO-SKIPPED, G-LO-PRECEDENCE,
//!   CHECK-NO-DECODE, CHECK-NO-HEADER.
//! - **I-TREE's write side** (§6.1; card A-4a-C, `write.rs` and `plan.rs`):
//!   the writer changes only pages of a path it holds exclusively, top-down,
//!   and a split's separator is the shortest one between the halves
//!   (§6.4, P-SEPARATOR), so every descent routes as §6.1 says. Tests
//!   `tree_model_exact` (the oracle is a `BTreeMap` over §6.1 and §9.1
//!   alone), `split_orders_exhaustive`, `split_separator_shortest`,
//!   `split_prefers_group_boundary`, `split_boundaries_every_page_size`
//!   (each with the test's own oracle for the separator and the split point);
//!   mutants SPLIT-OFF-BY-ONE, SEP-NOT-UPDATED, SEP-NOT-SHORTEST,
//!   SPLIT-IGNORES-GROUPS, LEAF-SAFE-INNER-COST.
//! - **T-COUPLING** (§6.2: "Writers use latch coupling ... release every
//!   ancestor once the latched child is *safe*"; card A-0-F4: the test asserts
//!   the structure): a split never reaches past its retained path, and one
//!   that would is an engine invariant violation, XX000. Tests
//!   `tree_model_exact`, `split_without_retained_ancestor_refused` (through
//!   `BTree::insert_early_release`, the seed's X-0-F1-F1 hook); mutants
//!   COUPLING-EARLY-RELEASE, G-ERR-AS-ROOT.
//! - **Reader coupling and the cold-page restart** (§6.2: "Readers use shared
//!   latches, top-down. They hold the parent while they latch the child"; §5.3:
//!   "A reader's hold includes no page read"; §5.4 "The load": "A page being
//!   loaded is not resident"). A reader holds no gate, latches each parent
//!   shared until its child is latched, and on a child that is not resident
//!   releases every latch and pin before it pins the child holding nothing
//!   (`read.rs`), and keeps the cold page's pin until the next descent has
//!   pinned that page again. Test `get_seek_on_built_trees` (the oracle is a
//!   `BTreeMap`); `reader_restarts_on_cold_child` and
//!   `reader_waits_for_load_unlatched`, which are card evidence for S-STORE
//!   §15.1's `t_root_latch_fair` cold variant, judged there at A-4a-E;
//!   `reader_keeps_its_cold_pin` (card A-4a-B's rework); mutants
//!   READER-IO-UNDER-LATCH, READER-WAIT-UNDER-LATCH, SEEK-BOUND-EXCLUSIVE.
//! - **The height bound's descent half** (§5.4: "A descent that would pin a
//!   page at depth `H + 1` stops with 53200 before that pin, which a client
//!   read returns to its caller"; R-1-memory §4.5). `H` is
//!   [`Pool::height_bound`], read at each descent from the root: a tree of
//!   exactly `H` levels reads and checks, and the page at depth `H + 1` is
//!   never pinned. Tests `reader_height_bound` (HEIGHT-DESCENT-UNCHECKED's
//!   reader half), `height_bound_admits_a_tree_of_h_levels` (card A-4a-B's
//!   rework: the boundary), `height_bound_seams`, `test_h_min_knob`, and,
//!   with the writer's half, `t_height_bound` and `t_height_bound_lowered`
//!   (card A-4a-C); mutants HEIGHT-DESCENT-UNCHECKED, H-LOWER-IGNORED,
//!   H-MIN-IGNORED, HEIGHT-SPLIT-UNCHECKED.
//! - **The height bound's split half** (§5.4: "An operation whose reservation
//!   includes a root split of a tree of `H` levels raises 53200 before its
//!   first mutation"; card A-4a-C, `write.rs` L4 and `plan.rs` step 5): the
//!   plan is made on owned copies, `PlanReady` fires, and a root split of a
//!   tree of `H` levels fails the insert before its first mutation, which
//!   poisons the store. Tests `t_height_bound`, `t_height_bound_lowered`;
//!   mutants HEIGHT-SPLIT-UNCHECKED, HEIGHT-DESCENT-UNCHECKED.
//! - **§5.6's allocation arm, A1–A5** (`alloc.rs`): the allocation is the
//!   operation's first mutation, taken under the gate in one hold of the
//!   free-set lock; a restart happens only before it, keeps the reserved
//!   frames and the MapLeaf pins it still needs, drops an emptied MapLeaf's
//!   pin before it pins another, and makes the MapLeaf resident in a gated
//!   operation of its own, the frame first and the MapInner's latch released
//!   before any load or wait, and a restart for a frame reserves holding
//!   nothing and keeps the frame across the retry. Tests
//!   `create_makes_empty_leaf_root`, `create_grows_map`,
//!   `restart_finds_mapleaf_made`, `restart_drops_emptied_mapleaf` (card
//!   evidence for RESTART-KEEPS-EMPTY-MAPLEAF, S-STORE §15.1's pool-floor
//!   variant at A-4a-E), `create_restart_bound` (card evidence for
//!   ALLOC-RETRY-LOWEST, judged at A-4a-C), `create_waits_for_load_unlatched`
//!   (card evidence for CREATE-WAIT-UNDER-MAPLEAF, S-STORE §15.1's case (l)
//!   at A-4a-E); and, from card A-4a-B's rework,
//!   `create_keeps_the_mapleaf_pins_from_taken` (A2's pins),
//!   `restart_drops_emptied_pin_before_pinning_another` (the order, and the
//!   reserved frame kept), `create_restarts_for_no_frame`; mutants
//!   RESTART-KEEPS-EMPTY-MAPLEAF, ALLOC-RETRY-LOWEST, CREATE-WAIT-UNDER-
//!   MAPLEAF, MAPLEAF-CREATE-AGAIN, A4-NO-GROWTH; and, at card A-4a-C,
//!   `t_alloc_restart_progress` (ALLOC-RETRY-LOWEST on A-3c's allocator),
//!   `t_alloc_restart_progress_no_free` (ALLOC-NEW-MAPLEAF-IN-PLACE),
//!   `t_alloc_restart_progress_dirty` (DIRTY-MAPLEAF-PIN-DROPPED),
//!   `split_waits_for_load_unlatched` (CREATE-WAIT-UNDER-MAPLEAF on a
//!   split's creation).
//! - **I-ROOT-STABLE's creation half** (§6.3: "A tree's root LPID is fixed
//!   when the tree is created and never changes"; §6.8 "allocates a root
//!   leaf"). [`BTree::create`] returns a handle whose root is the one LPID it
//!   allocated, and records it nowhere: that is the directory's own creation
//!   ([`Directory::create`]) and S-STORE §15's stand-in S5, a second tree made
//!   by a test-only call. A tree of the store's is made by
//!   [`Directory::create_tree`] (`dir.rs`), with its directory entry and its
//!   entry in the root table (`roots.rs`; §6.8; card A-7b-B).
//!   Tests `create_makes_empty_leaf_root` (the root is LPID 1 and `pages()` is
//!   `[1]`), `create_grows_map` (each root is the LPID `create` returned).
//! - **I-ROOT-STABLE's split half** (§6.3: "Root split: move the root's cells
//!   into two new pages and rewrite the root as an inner page with two
//!   children"; card A-4a-C, `write.rs` L9): a root split leaves the root's
//!   LPID and its header identity where they are. Test `row_i_root_stable`
//!   (after every root split the root LPID is the original and a descent from
//!   it reads every key); mutant ROOT-MOVES.
//! - **The restart rule** (§5.6 "Restart": "An operation restarts only before
//!   its first mutation; an LPID allocation counts as one"; "After its first
//!   mutation an operation never restarts"; card A-4a-C): the writer restarts
//!   only before L7's `Taken`, and from L8 on every error fails the
//!   operation; the `Restart` and `GateReleased` events report the flag as it
//!   is. Tests `t_split_reserve_order` and its variants (every `Restart` has
//!   `mutated: false`), `create_makes_empty_leaf_root`; mutant
//!   SPLIT-RESERVE-AFTER-PRUNE.
//! - **The split's atomicity and reservation order** (§6.4 "Atomicity": "The
//!   insert decides whether it splits from the prune's marks, before the
//!   prune mutates"; "An insert that does not split reserves nothing"; §5.6:
//!   "A split's reservation precedes its prune"; §10.3: the prune "must run
//!   before a leaf split", "in one page mutation"; open point OP-C2, the
//!   reservation is exact; card A-4a-C, `write.rs` L2–L8 and `plan.rs`): the
//!   fit tests and the plan run on owned copies, L5–L7 reserve exactly what
//!   the plan needs before the first mutation, and L8 (2) applies exactly the
//!   marks. Tests `t_split_reserve_order` and its variants,
//!   `t_split_reserve_order_marks_fit`, `split_boundaries_every_page_size`,
//!   `tree_model_exact` (`leak_check`); mutants SPLIT-RESERVE-AFTER-PRUNE,
//!   SPLIT-RESERVE-ALWAYS, RESERVE-OVER, ROOT-RESERVE-ONE, PRUNE-NOT-APPLIED.
//! - **I-LINK-ATOMIC's split half** (§5.6: "An operation that allocates
//!   several LPIDs, such as a split that also splits its parent, takes them
//!   in one hold of the free-set lock"; an LPID is taken in the gated
//!   operation that links it): L7 takes the plan's LPIDs in one call and L8
//!   creates and links each. Tests `t_alloc_restart_progress`,
//!   `tree_model_exact` (`leak_check`), `split_boundaries_every_page_size`
//!   (the LPID counts); mutants ALLOC-RETRY-LOWEST, RESERVE-OVER.
//! - **The MapLeafs of the pages to dirty are pinned first, and kept across a
//!   restart** (§5.6 "Restart": "the operation pins it before its first
//!   mutation, reading a cold one in place only where §5.3 lets it read, with
//!   no inner page's exclusive latch held, and otherwise restarting to pin
//!   it. A restart keeps these pins with its reservation's"; card S-MU; open
//!   point OP-C3, the writer always restarts; §4.1 "Residency"): L5 pins each
//!   clean page's MapLeaf before the first mutation, a cold one restarts the
//!   operation pinning it holding nothing, and a retry keeps the pins and
//!   releases those no planned page needs (`op.rs`'s `restart`). Tests
//!   `t_split_reserve_order`'s dirty variant, `t_alloc_restart_progress_dirty`,
//!   `t_alloc_restart_progress_no_free` (the probes); mutants
//!   DIRTY-MAPLEAF-UNDER-P, DIRTY-MAPLEAF-PIN-DROPPED, DIRTY-MAPLEAF-UNPINNED.
//! - **The prune's application** (§10.3: the prune "must run before a leaf
//!   split", "in one page mutation", and deletes exactly what `prune::marks`
//!   marked with the `w` the prune will use; §6.4: it "applies exactly those
//!   marks"): L8 (2) removes the marked cells, highest slot first, in the
//!   leaf's one mutation. Tests `split_boundaries_every_page_size` (family
//!   (B)), `t_split_reserve_order` (the pruned versions are gone); mutant
//!   PRUNE-NOT-APPLIED.
//! - **I-ENTRY-UNIQUE** (§9.1: inserting an ordinary entry whose key exists
//!   "with an identical value: a no-op"; "with a different value: XX001"):
//!   [`BTree::insert`] answers [`Inserted::Identical`] and mutates nothing,
//!   or fails `Corrupt`, which poisons. Tests `insert_existing_key`,
//!   `tree_model_exact` (`ReInsert`); mutants DUP-OVERWRITES.
//! - **The write-side check is XX000** (§3.2 "Apply never sees it"; §9.2: an
//!   error of another class inside a gated operation is an engine invariant
//!   violation; A-2-F3; open point OP-C4): `insert` refuses a key past
//!   `K_MAX` and an entry `validate_entry` refuses, one whose value names a
//!   chain among them, with `Invalid`, through `fail_stop`, before the gate; a
//!   value past `V_INLINE` goes into a chain (card A-5-B). Tests
//!   `tree_size_checks_every_page_size`, `insert_validates_entries`; mutants
//!   G4-TREE-KMAX-PLUS1, VALIDATE-OFF.
//! - **One mutation entry point** (§5.6: a page is marked dirty before its
//!   first mutation, at the gate's epoch; `write.rs`'s `mutate`): test
//!   `mutation_takes_current_epoch`; mutant MUTATE-OLD-EPOCH.
//! - **I-PACK, the pack step** (§6.5 "Pack step: merge and redistribution":
//!   "The step preserves the multiset of entries, I-TREE and every key's
//!   subtree bound"; "merge iff it fits in `F_PACK·U`"; "A pack step never
//!   splits"; its "Parent-overflow skip"; card A-4b, `pack.rs`): the step is
//!   planned on owned copies of `P`, `L`, `R` and applied under their
//!   latches, in the order `P`, `L`, `R`; a merge moves all of `R` into `L`
//!   (an inner merge pulling `P`'s separator down) and frees `R`, a
//!   redistribute moves the longest prefix that keeps `L` within the budget
//!   and replaces `P`'s separator, and a redistribute whose new separator
//!   does not fit `P` is skipped with nothing changed. Tests
//!   `row_i_pack_leaf`, `row_i_pack_inner`, `pack_skip_changes_nothing`,
//!   `tree_model_exact_delete`; mutants PACK-DROP-LAST, PACK-OVERFILL,
//!   PACK-SEP-STALE, MERGE-INNER-NO-SEP, MERGE-KEEPS-LEFT-SEP, SKIP-APPLIED.
//! - **I-LINK-ATOMIC's free half** (§5.6: an LPID is "unmapped in the same
//!   gated operation that removes its last, after removing it"; §4.2
//!   "Freeing": "a mutation of the page and of its map entry, both through
//!   `write_guard`"; A-3a's OBL-1 and OBL-5; card A-4b, `free.rs`): the
//!   merged page and a collapsed root's child are freed by the operation
//!   that unlinked them, in the order `mutate` (the page's half, which
//!   copies a page at `e − 1` so the closing image keeps it), the entry to
//!   null (through `write_guard` on the MapLeaf), the frame freed and clean,
//!   the home superseded, the LPID released, then the `Freed` event; the
//!   MapLeafs of the pages it frees are pinned before the operation's first
//!   mutation (§5.6 "Restart"). Tests `free_after_flip_copies_the_page`,
//!   `free_order_events`, `freed_held_page_is_clean`, `row_i_lpid_exact_s2`,
//!   `t_free_in_the_pack_s_operation`, `t_delete_pins_freed_mapleaf_first`;
//!   mutants LEAK-ON-PACK, FREED-FRAME-WRITTEN, FREE-OUTSIDE-OP,
//!   FREE-BEFORE-UNMAP, FREE-LEAVES-DIRTY, FREE-SKIPS-WRITE-GUARD,
//!   DELETE-RESTART-AFTER-MUTATION.
//! - **I-ROOT-STABLE's collapse half** (§6.3: "Root collapse: when the root
//!   is an inner page with one child, copy the child's content into the root
//!   and free the child"; "A tree's root LPID is fixed when the tree is
//!   created and never changes"; card A-4b, `pack.rs`'s `collapse`): a merge
//!   that leaves the root one child, in the same operation, rewrites the
//!   root under its own LPID from the child's cells and frees the child.
//!   Tests `row_i_root_stable_collapse`, `row_i_lpid_exact_s2`,
//!   `tree_model_exact_delete`; mutants ROOT-MOVES (its collapse form),
//!   COLLAPSE-KEEPS-CHILD.
//! - **The delete's coupling** (§6.5 "Who calls pack": a delete that
//!   descends from the root under latch coupling "may pack the affected leaf
//!   with its right neighbour, or its left neighbour if it is the rightmost
//!   child, when `used < U/4`, while it still holds the parent"; §6.2; the
//!   descent shared by both writers, `write.rs`'s `descend` under its
//!   `Safe::Delete` policy; card A-4b, `delete.rs`): the descent keeps the
//!   leaf's parent unless the leaf cannot fall under `U/4` from one removal,
//!   the removal is decided on an owned copy and packs only when the parent
//!   is held, the left neighbour of a rightmost leaf is latched after the
//!   leaf's latch is released and before it is taken again (§6.5's order),
//!   and a cold neighbour restarts with its cold pin kept past the retry's
//!   leaf. Tests `delete_coupling_keeps_the_parent_it_needs` (A-0-F4: the
//!   structure), `delete_removes_and_absent_is_nothing`,
//!   `delete_restarts_on_cold_neighbour`, `delete_size_checks_every_page_size`
//!   (A-2-F3), `tree_model_exact_delete`; mutants DELETE-SAFE-LAX,
//!   DELETE-PACK-LEFT-FIRST, DELETE-NO-PACK, DELETE-SIZE-CHECK-OFF,
//!   COLD-NEIGHBOUR-PIN-DROPPED.
//! - **I-SPACE's count and the sweep's traversal** (§11: "every leaf has
//!   `used > F_PACK·U − C_max` ... with two exceptions: the rightmost child
//!   of each inner page, and the at most `skips` leaves whose pack step was
//!   skipped"; "no non-root inner page has `used < U/4`, except the
//!   rightmost child of each inner page and the at most `skips` pages whose
//!   pack was skipped. This holds at every tree height"; §10.4 step 4: "add
//!   any parent-overflow skip to the token's count"; §10.4 "Sweep report";
//!   card A-4b-B, `sweep.rs`): a leaf step marks through the caller's
//!   [`GcStep`], deletes the marked cells and packs `L` with `R`; a
//!   `Skipped` pack adds one to the token's count, once; a step answers
//!   [`Swept::Done`] with that count only at "tree end" with no cascade
//!   under way. Tests `row_i_space_height_4` (two fixtures, of height 4 and
//!   3, after a complete sweep, judged by an oracle of the test's own over
//!   `page::usable`), `row_i_space_forced_skip` (a forced skip, counted,
//!   then taken by the next sweep); mutants PACK-OFF, SKIP-UNCOUNTED.
//! - **The cascade's reach** (§10.4 step 5: "Rightmost child: go up. ...
//!   `G`'s children are now done too, so run `finish(G)`"; "pack right ...
//!   `X_r` is `X`'s **right** neighbour (never its left one, §6.5)"; "If the
//!   pack moved cells from `X_r` into `X` ... run the **junction walk**
//!   from `X`"; "If `c` is the leaf `L`, stop. The leaf step that follows
//!   packs `L` with `c_r`"; "otherwise the position becomes 'from `f`'";
//!   §6.3's collapse; card A-4b-B, `sweep.rs`): `finish` goes up through
//!   rightmost children, packs an inner page only with its right neighbour
//!   and only under `U/4`, a pack that moved cells into a page starts the
//!   junction walk, which re-checks the page's former rightmost child one
//!   level at a time and ends at the leaf with the position unchanged, and
//!   every other end sets the position to the step's fence; a one-child
//!   root is collapsed, one collapse per call, through `pack::collapse`
//!   alone, so the root's copy after a flip is `write_guard`'s there. Tests
//!   `sweep_visits_every_leaf_once` (every leaf but the last is a pack's
//!   left page exactly once, with short and with long separators),
//!   `sweep_resumes_mid_cascade` (the token after every call),
//!   `sweep_collapses_a_one_child_root`,
//!   `sweep_collapse_after_flip_copies_the_root` (the collapse alone copies
//!   the root at `e − 1`: verdict A-4b's G9), `sweep_passes_an_empty_leaf`,
//!   `row_i_space_height_4`; mutants SWEEP-PACK-LEFT, CASCADE-ONE-LEVEL,
//!   JUNCTION-SKIP, SWEEP-NO-ADVANCE, FENCE-WRONG, SWEEP-NO-COLLAPSE,
//!   COLLAPSE-ROOT-NO-COPY, EMPTY-RIGHT-NO-ADVANCE.
//! - **I-LATCH in the traversal** (§10.4 "Per step": "latches only
//!   top-down and left to right"; §10.4 "Latching": "Each pack is its own
//!   gated operation, reached by a fresh descent toward `x` that latches
//!   the parent first"; §6.5 "Inner pages": "by a **re-descent** that
//!   latches the parent first. Nothing ever latches a parent after its
//!   child"; §6.5's left pack of a delete: "it releases the leaf and, still
//!   holding the parent exclusively, latches the neighbour and then the
//!   leaf"; card A-4b-B, `sweep.rs`): every step, and every re-descent of
//!   a delete, is one gated operation that latches a fresh path top-down
//!   through `write.rs`'s `descend`, keeps only the pages it needs, and
//!   latches a sibling after its left neighbour and with nothing deeper
//!   held: in one function for every right sibling (`sweep.rs`'s
//!   `latch_right_after`, PACK-RIGHT-FIRST's site) and in `delete.rs`'s
//!   `latch_neighbour` for a delete's left or right one. Tests
//!   `sweep_step_shape` (at `PackReady` the path holds `P`, `L` and `R`
//!   and nothing above), `sweep_visits_every_leaf_once`,
//!   `delete_cascades_to_the_root`; mutants SWEEP-DROPS-PARENT,
//!   SWEEP-PACK-LEFT.
//! - **The restart rule of a step and of the re-descent** (§5.6 "Restart":
//!   "An operation restarts only before its first mutation"; §10.4 step 1:
//!   "A non-resident page makes the step release everything, pin the page,
//!   and restart"; §5.4's path term: "plus the one page a restart pinned
//!   cold ..., which its retry's descent reaches or releases"; §6.5 "Inner
//!   pages": inner pages "whose `used` falls below `U/4` after a pack
//!   removed a child are packed under their parent"; card A-4b-B,
//!   `sweep.rs` and `delete.rs`'s `pack_under`): a cold sibling restarts
//!   with the whole path's length plus one as its depth, so its kept pin
//!   lasts until the sibling is latched, not until the retry's descent
//!   passes the sibling's depth; the token changes only once its operation
//!   has ended, so a restart leaves it as it was; and a delete whose pack
//!   merged re-descends once per level, from the leaf's parent up, packing
//!   each inner page the merge left under `U/4` under its own parent, in a
//!   gated operation of its own, until a level names the root or a pack
//!   moved nothing. Tests `sweep_step_restarts_on_cold_page` (a leaf's
//!   sibling and an inner page's), `delete_cascades_to_the_root` (the
//!   right-neighbour and the left-neighbour form, three gated operations),
//!   `sweep_step_poisoned_store`; mutants SWEEP-COLD-PIN-DROPPED,
//!   DELETE-NO-CASCADE.
//! - **An overflow chain's read** (§6.7 "Reading without the leaf latch";
//!   §5.3; §5.4 "What a pin finds"; card A-5, `chain.rs`):
//!   [`BTree::read_chain`] holds nothing between two of a chain's pages and one
//!   pin with its shared latch on a page, and takes no gate; the caller's
//!   registered snapshot is what keeps the chain. Every damage is XX001 and
//!   poisons nothing: a page unmapped, freed, of another kind or id, or past
//!   every map position, and a field other than the entry's reference and the
//!   page's place say, the chain's first LPID and its value's check among them
//!   (§6.7 "Whose page it is"; card A-5-OWNER: `t_chain_owner`). The walk is bounded by the length's page count, a page
//!   out of its place ends it, and memory grows by the pages read, never by
//!   the length. [`BTree::check`] and [`BTree::pages`] walk every chain, sum
//!   its bytes and refuse a page reached twice. Tests `overflow_page_bodies`,
//!   `overflow_page_refusals`, `chain_read_and_check`, `chain_damage_reads`,
//!   `chain_walks_hold_one_page` (card A-5-B); mutants INDEX-UNCHECKED,
//!   USED-UNCHECKED, LAST-UNCHECKED, KIND-UNCHECKED,
//!   WILD-LPID-XX000, LENGTH-ZERO, PAGES-TRUNCATED,
//!   CHECK-SKIPS-CHAINS, CHECK-NO-DUPLICATE, CHECK-CHAINS-AS-TREE-PAGES,
//!   G1-PREVIOUS-PIN-KEPT, G2-CHECK-WALKS-UNDER-LEAF, G5-PAST-END-EMPTY,
//!   G7-READ-NO-BROADCAST.
//! - **I-LINK-ATOMIC's chain half: the build** (§5.6: "An LPID becomes mapped
//!   in the same gated operation that inserts its first reference"; §6.7
//!   "Building"; card A-5-B, `write.rs`'s `settle_chains` and `chain.rs`'s
//!   `build`): [`BTree::insert`] takes a value past `V_INLINE`, places the
//!   cell of its reference with first LPID 0, any split included, releases
//!   everything but that cell's page, builds the chain front to back and
//!   writes the first LPID into the cell, in one gated operation and one hold
//!   of the page's latch. The build restarts nothing: it waits for a frame,
//!   and reads or makes a MapLeaf in place under the operation's gate
//!   (`alloc.rs`). An entry that is there with its chain is compared
//!   page by page under its leaf's latch alone, and nothing is mutated (§6.7
//!   "Comparing"; card A-5-E: `chain_identical_and_different`,
//!   `chain_compare_stops_at_a_difference`,
//!   `chain_compare_waits_for_no_tree_page`,
//!   `chain_compare_sees_a_page_freed_after_the_look`). A sweep that marks an
//!   entry with a chain is refused before any mutation (§10.4 "Chains
//!   first"). Tests `chain_round_trip`, `chain_reinsert_is_refused`,
//!   `chain_build_makes_mapleafs`, `chain_build_after_flip_images`,
//!   `chain_build_after_splits`, `t_chain_build_shape`,
//!   `chain_waits_for_a_frame`, `sweep_refuses_a_chain_mark`, `chain_two_builds_one_mapleaf`,
//!   `chain_build_against_flip`; mutants CHAIN-BUILD-UNDER-P,
//!   BUILD-OLD-EPOCH, PATCH-SKIPPED, PATCH-LEFT-LEAF, INLINE-BOUND, OWN-GATE,
//!   MAPLEAF-CREATE-UNCONDITIONAL, CURRENT-MAP-DROPPED, PINS-KEPT,
//!   IDENTICAL-UNCOMPARED, IDENTICAL-LEN-ONLY, NO-EARLY-STOP,
//!   IDENTICAL-UNDER-P, SWEEP-FREES-NO-CHAIN.
//! - **I-LINK-ATOMIC's chain half: the free** (§5.6: "and unmapped in the same
//!   gated operation that removes its last, after removing it"; §6.7
//!   "Freeing"; card A-5-C, `chain.rs`'s `free`): [`BTree::put`] over an entry
//!   and [`BTree::delete`] free the chain the entry named once the cell is
//!   replaced or gone, holding only the entry's leaf; each page goes through
//!   `free.rs`'s order, so an open image keeps its content. A put frees the
//!   old chain before it builds the new one; a delete of such an entry never
//!   packs. [`Over::Same`] and [`BTree::delete_same`] change nothing unless
//!   the entry is the one the caller read. Tests `chain_put_and_delete_forms`,
//!   `chain_after_flip_images`, `chain_put_and_delete_many`,
//!   `t_replace_free_shape`, `chain_damage_frees`,
//!   `chain_free_refuses_a_wrong_length`, `chain_replace_is_no_gc_mutation`,
//!   `chain_free_waits_for_no_tree_page`,
//!   `chain_free_sees_a_page_freed_after_the_look`,
//!   `chain_replace_against_flip`, `chain_read_against_replace`; mutants in
//!   `chain.rs`, SAME-UNCHECKED, SAME-ABSENT-INSERTS, DELETE-SAME-UNCHECKED.
//! - **An LPID that bytes name** (§5.3 "A child that damage names"; card
//!   A-5-D, `lpid.rs`): refused with XX001 if it is null, past every map
//!   position or a page the operation holds, before the pool is asked for it;
//!   if the page is freed or no tree page, before its latch is waited for;
//!   and if it is freed, again under the latch. Tests `t_damaged_child`,
//!   `t_damaged_child_freed_after_the_look`, `a_root_that_names_no_tree`,
//!   `frame_kind_follows_the_page`; mutants in `lpid.rs`.
//! - **Fail-stop** (§9.2; the table below). Tests `read_faults_never_poison`,
//!   `create_exists_is_damage`, `create_restart_meets_poison`; and, from card
//!   A-4a-B's rework, `read_broadcasts_after_releasing` (a read's XX000 is
//!   followed by the broadcast, after the release),
//!   `read_rejects_cell_naming_lpid_zero` and `read_rejects_unmapped_child`
//!   (a read's XX001 marks nothing), and, from card A-4a-C,
//!   `insert_existing_key` (the mark precedes the insert's first release);
//!   mutants READ-POISONS, CREATE-EXISTS-ACCEPTED, POISON-AFTER-RELEASE,
//!   RESTART-ON-STOPPED, INSERT-ERR-NO-POISON.
//!
//! # Fail-stop (§9.2), kept by every function
//!
//! | Call | Error | Poisons |
//! |---|---|---|
//! | any call on a poisoned store | `Stopped(class)`, from the entry check ([`Poison::check`]) before anything | no: it is marked already |
//! | [`BTree::create`], [`BTree::insert`], [`BTree::put`], from the gate's first acquisition to its end, restarts included; and the writes' sizes and validity, before the gate | every error, a lower layer's included: an entry `insert` refuses is XX000, since "Apply never sees it" (§3.2); an entry that is there already is compared with its chain, and a chain page that is wrong or data that differ is XX001 (§9.1; card A-5-E); a chain's build adds one error of its own, XX001 for a frame that holds a live page under an LPID the allocator called free, and passes on everything else as the pool raises it (card A-5-B); a page of the replaced chain that is wrong is XX001 (card A-5-C) | yes: [`Pool::fail_stop`] with the whole context, which marks with [`Context::Operation`] before the context is dropped and broadcasts after (an error of a class outside §9.2's five becomes XX000) |
//! | [`BTree::delete`], [`BTree::delete_same`], and each re-descent it makes after a merging pack (§6.5 "Inner pages") | as [`BTree::insert`]'s operation, before the gate and from its first acquisition to its end; a page of the entry's chain that is wrong is XX001 (card A-5-C) | yes, as above |
//! | [`BTree::sweep_step`], from the gate's first acquisition to its end, restarts included; and a token whose cascade names level 1 or none, before the gate | every error, a lower layer's included; an index the rule's [`Marks`] names past its list, a list not ascending, or a mark on an entry that holds an overflow chain (§10.4 "Chains first"; card A-5-B), is `Invalid` (XX000), as "Apply never sees it" (§3.2) | yes, as above, with one exception: a [`StoreError::HeightBound`] met by the step's own descent before the operation's first mutation marks nothing, and one that the rule itself answers marks, since the step "has changed nothing: it releases its latches, pins and the gate and ends without the mark" (§9.2 "A tree too tall for a background step"; card A-4b-B-F1) |
//! | [`BTree::get`], [`BTree::seek_ge`], [`BTree::read_chain`], [`BTree::check`], [`BTree::pages`] | `Corrupt` (XX001; for an LPID the bytes name: `lpid.rs`), `Env` (58030), [`StoreError::HeightBound`] (53200), and `read_chain`'s `OutOfMemory` (53200) for data memory has no room for | no ("Client reads never poison"; §5.4: "which a client read returns to its caller") |
//! | the same | an XX000 a lower layer raised, which marked already | the read drops what it holds, then calls [`Pool::broadcast`] (§9.2 item 4: the poisoner releases, **then** broadcasts) |
//! | [`BTree::read_chain`] of a value that names no chain | `Invalid` (XX000), the caller's mistake and not damage | yes ("wherever it is raised, a client read included"), then the broadcast |
//!
//! Every acquisition the tree makes is a `buf` call, and each checks the mark
//! before it acts and again once it holds what it took (card A-3c-B's
//! BUF-CHECK); the tree adds no acquisition and no wait of its own, so every
//! wait it reaches has the mark in its predicate and is reached by the
//! broadcast (BUF-WAIT-MARK, BUF-BROADCAST). Every error the tree itself makes
//! inside `create` (`Corrupt` for a creation that finds its LPID live,
//! `Internal` for a restart after a mutation) and inside `insert` (`Corrupt`
//! for a re-insert with a different value, a pin that finds a referenced
//! LPID unmapped or a creation that finds its LPID live, `HeightBound`, and
//! `Internal` for a plan/apply drift or a restart after a mutation) is raised through `fail_stop` while the context
//! is still held. A restart makes no mark (§9.2: "A restart is no failure").
//! A read raises nothing of its own above XX001 and 53200: an LPID a page
//! references that a pin finds unmapped is `Corrupt` ("a pin that finds a
//! referenced LPID unmapped has found damage (XX001, §9.2)"), and so is
//! an LPID the bytes name that `lpid.rs` refuses.
//!
//! [`Poison::check`]: crate::poison::Poison::check
//! [`Context::Operation`]: crate::poison::Context::Operation

mod alloc;
mod chain;
mod check;
mod delete;
mod dir;
mod droptree;
mod free;
mod lpid;
mod named;
mod op;
mod pack;
mod plan;
mod read;
mod roots;
mod sweep;
mod write;

pub use dir::{Created, Directory};
pub use droptree::{DropWalk, Dropped, Walked};
pub use named::LiveTree;
use roots::Root;
pub use roots::{ROOT_ENTRY_BYTES, ROOT_TABLE_BYTES, RootName, Rooted, Tree, TreeKind, TreeState};

use core::fmt;

#[cfg(not(feature = "test-hooks"))]
use core::marker::PhantomData;

use nucleus_env::File;

#[cfg(feature = "test-hooks")]
use std::sync::Arc;

#[cfg(feature = "test-hooks")]
use crate::buf::PageKey;
use crate::buf::Pool;
use crate::store::StoreError;
use crate::sync::{Primitives, StdPrimitives};

/// A tree's shape, as [`BTree::check`] reports it: the seed's `TreeStats`
/// (card A-0), ported.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TreeStats {
    /// The tree's height in pages: a leaf root alone is 1.
    pub height: usize,
    /// How many tree pages, Leaf and Inner, are reachable from the root. The
    /// pages of overflow chains (§6.7) are not counted (card A-5).
    pub pages: usize,
    /// The bytes the pages' slots and cells occupy, over the usable bytes of
    /// every page (`pages × (page_size − 44)`).
    pub fill_factor: f64,
}

/// An entry as [`BTree::seek_ge`] answers it: its entry key and its entry
/// value, copied out of the leaf (S-STORE §6.1; §7).
pub type EntryPair = (Vec<u8>, Vec<u8>);

/// What [`BTree::put`] may find at its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Over<'a> {
    /// Nothing, or the identical entry (S-STORE §9.1, I-ENTRY-UNIQUE).
    Nothing,
    /// Exactly the entry value `.0`, as `get` answered it; else nothing
    /// changes (C-T0 v8 §2.4: a settle is conditional on the entry's
    /// identity).
    Same(&'a [u8]),
    /// Whatever is there, which the put replaces (S-STORE §14, "Chunk
    /// supersede").
    Any,
}

/// What a [`BTree::put`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Put {
    /// The key was absent; its entry is there now.
    New,
    /// The identical entry was there; nothing changed.
    Identical,
    /// The entry was replaced and its chain, if any, freed.
    Replaced,
    /// [`Over::Same`] did not hold; nothing changed.
    Changed,
}

/// What [`BTree::insert`] did (card A-4a-C, Work 1; S-STORE §9.1
/// I-ENTRY-UNIQUE).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Inserted {
    /// The entry was new to the tree, or a version its group did not hold:
    /// it is in a leaf now.
    New,
    /// The tree held the entry with the same value: nothing changed (§9.1:
    /// "with an **identical** value: a no-op").
    Identical,
}

/// What [`BTree::delete`] did (card A-4b, Work 7; S-STORE §6.1: "Leaves hold
/// entries with strictly ascending keys").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deleted {
    /// The tree held the entry: its cell is removed.
    Removed,
    /// The tree held no entry with the key: nothing changed.
    Absent,
}

/// What one pack step did (card A-4b, Work 5; S-STORE §6.5's three outcomes
/// and its "Parent-overflow skip"), as [`BTree::pack_for_tests`] answers it
/// and [`TreeEvent::PackReady`] reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackOutcome {
    /// §6.5 "Merge": `used(L) + used(R)`, plus the separator's cell for
    /// inner pages, is `≤ F_PACK·U`; all of `R`'s cells moved into `L` and
    /// `R`'s LPID was freed.
    Merged,
    /// §6.5 "Redistribute": "the **longest prefix** that keeps `used(L) ≤
    /// F_PACK·U`" of `R`'s cells moved into `L`, children and separators
    /// through `P` for inner pages.
    Redistributed {
        /// How many cells moved from `R` to `L`.
        moved: usize,
    },
    /// §6.5 "Full": "The cell that would enter `L` first ... does not fit",
    /// so `L` already holds more than `F_PACK·U − C_max`: nothing changed.
    Full,
    /// §6.5 "Parent-overflow skip": a redistribute whose new separator is
    /// "longer than the old one by more than `P`'s free space", "skipped
    /// instead, and nothing changes".
    Skipped,
}

/// Where a sweep resumes (card A-4b-B, Work 1; S-STORE §10.4 "Fixed `w`":
/// the token holds "the **resume position**: 'after entry key `x`' or 'from
/// key `f`'").
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Position {
    /// "After entry key `x`" (§10.4 step 5: "the resume position becomes
    /// 'after `R`'s last entry key'"; "the position stays 'after `x`'"): the
    /// descent for `x` reaches the leaf that held it, and the entries past
    /// the position are those with a key greater than `x`.
    After(Vec<u8>),
    /// "From key `f`" (§10.4 step 1: the fence `f` is "the lowest separator
    /// to the right of the path, or 'tree end'"; "After the cascade":
    /// "the position becomes 'from `f`'"): the entries past the position are
    /// those with a key at or above `f`. `None` is "tree end", which no
    /// entry is past (SF-2).
    From(Option<Vec<u8>>),
}

/// The cascade's progress (card A-4b-B, Work 1; S-STORE §10.4 step 5
/// "Addressing": "count levels from the leaves (a leaf is level 1). Each
/// page of the cascade is addressed by `x` and its level: the page at that
/// level on the path to `x`"; "The token records the cascade's progress
/// (`x`, the current level, and whether a junction walk is under way)"), and by
/// the fence the sweep goes on from. `x` is the position's own key ([`SweepPos::position`]) and is not stored
/// twice (card A-4b-B, Notes Q1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cascade {
    /// The level of the page the next call works on, on the path to the
    /// position's key: a leaf is level 1, its parent 2, and so on; the root
    /// is the tree's height. A level at or above the height names the root
    /// (§6.3: a collapse moves the root's content down a level, which a
    /// depth from the root would not survive).
    pub level: u32,
    /// Whether a junction walk is under way from that page (§10.4 "The
    /// junction walk": it "has just gained cells from its right neighbour")
    /// rather than its `finish` (§10.4 step 5).
    pub junction: bool,
    /// The fence `f` of the leaf step that started the cascade (§10.4 step 1),
    /// `None` for "tree end": that step saw every entry below it, so the sweep
    /// goes on from it when the cascade ends. It is not read again: beside the
    /// sweep a merge may bring entries at or above `f` below a page of the
    /// path, and the path's fence is then past them (card A-4b-SWEEP).
    pub fence: Option<Vec<u8>>,
}

/// The traversal half of §10.4's token (card A-4b-B, Work 1; §10.4 "Fixed
/// `w`": the token stores `w`, "the carried state", "the **resume
/// position**" and "the running count of parent-overflow skips"). `w` and
/// the carried state are card B-3's; a sweep composes its token from them
/// and this.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepPos {
    /// The resume position.
    pub position: Position,
    /// The cascade under way, if any (§10.4 step 5).
    pub cascade: Option<Cascade>,
    /// How many pack steps were skipped for a parent-overflow so far (§6.5
    /// "Parent-overflow skip": "The caller counts the skip (the sweep
    /// reports it, §10.4)").
    pub skips: u64,
}

impl SweepPos {
    /// A sweep's start (card A-4b-B, Work 1): "from" the empty key, so at
    /// the tree's first entry; no cascade; 0 skips.
    pub fn start() -> Self {
        SweepPos {
            position: Position::From(Some(Vec::new())),
            cascade: None,
            skips: 0,
        }
    }
}

/// What one call of §10.2's rule answers (card A-4b-B, Work 1; §10.4 step
/// 3 "Delete": "Delete the marked entries"): the entries the rule marked,
/// each list ascending and each an index into the list the rule was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Marks {
    /// The marked entries of `L`, as indexes into the rule's first list.
    pub l: Vec<usize>,
    /// The marked entries of `R`, as indexes into the rule's second list.
    pub r: Vec<usize>,
}

/// §10.2's rule as one sweep step calls it (card A-4b-B, Work 1; S-STORE
/// §10.4 step 2 "Mark": "Apply §10.2 in order to `L`'s entries past the
/// resume position, then to all of `R`'s, using the carried state. This is
/// sound by §10.1"): each cell an entry key and its entry value, in key
/// order. The rule itself, its carried state and `w` are card B-3's.
///
/// The step may call `marks` again for the same position after a restart
/// (§5.6, §10.4 step 1), so an implementor's state must not advance on a
/// call: it is a function of the two lists and what the implementor already
/// carries, never a step of its own.
pub trait GcStep {
    /// The entries to delete: of `l`, the leaf's cells past the resume
    /// position, and of `r`, all of the right sibling's cells (none, when
    /// the leaf has no right sibling).
    ///
    /// # Errors
    ///
    /// What the rule's own checks give; an error ends the step's operation
    /// through [`Pool::fail_stop`] (§9.2), a [`StoreError::HeightBound`] too:
    /// only the step's own descent ends without the mark. An index past its
    /// list, a list that is not ascending, or a mark on an entry that holds an
    /// overflow chain (§10.4 "Chains first") is `Invalid` (XX000) by the step.
    ///
    /// [`Pool::fail_stop`]: crate::buf::Pool::fail_stop
    fn marks(&mut self, l: &[(&[u8], &[u8])], r: &[(&[u8], &[u8])]) -> Result<Marks, StoreError>;
}

/// What one call of [`BTree::sweep_step`] answers (card A-4b-B, Work 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Swept {
    /// The step ended and the token names the next (§10.4 "Per step": one
    /// gated operation per call).
    Step,
    /// The sweep is complete (§10.4 "Sweep report": "A complete sweep
    /// returns `done` together with its count of parent-overflow skips"):
    /// the token's position is "tree end" with no cascade under way, and
    /// `skips` is its count.
    Done {
        /// The token's count of parent-overflow skips (§11 reads it).
        skips: u64,
    },
}

/// A B+tree (S-STORE §6) over a write-back [`Pool`]: every page is read
/// through the pool (§3.3 checked on every load), and the tree is named by its
/// root LPID, which is fixed at creation (§6.3). A tree of the directory is
/// reached through [`LiveTree`] instead, since it can be dropped (§6.8).
///
/// `H` is the pool's page file and `P` the pool's sync-layer backend, so the
/// tree runs under the interleaving harness wherever the pool does (S-STORE
/// §15). The handle holds no latch, no pin and no gate between calls (§5.3
/// "Latch scope").
pub struct BTree<'p, H: File, P: Primitives = StdPrimitives> {
    /// The pool every page is read through.
    pool: &'p Pool<H, P>,
    /// The root's LPID.
    root: u64,
    /// The test hook of the handle (Work 1), in a `test-hooks` build.
    #[cfg(feature = "test-hooks")]
    hook: Option<TreeHook>,
}

/// An event of a gated operation or of a read, fired at a test hook (card
/// A-4a-B, Work 1; S-STORE §15's hook-placed interleavings; `test-hooks`
/// only). Each variant's doc says when it fires and what the firing thread
/// holds then.
#[cfg(feature = "test-hooks")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeEvent {
    /// After the gate's shared acquire, before anything else of the attempt.
    /// The thread holds the gate, the pins a restart kept and the reserved
    /// frames.
    GateAcquired,
    /// Before `alloc_lpids`, which is asked for `lpids` LPIDs. The thread
    /// holds the gate, the reserved frames and the held MapLeaf pins.
    BeforeAlloc {
        /// How many LPIDs the attempt asks for.
        lpids: u32,
    },
    /// Once per operation, right after `alloc_lpids` answered `Taken`: the
    /// allocation is its first mutation (§5.6 "Restart": "an LPID allocation
    /// counts as one"). The thread holds the gate, the reservation and the new
    /// MapLeaf pins.
    FirstMutation,
    /// After [`TreeEvent::FirstMutation`], the free-set lock released: the
    /// LPIDs taken. The thread holds as for `FirstMutation`.
    Allocated {
        /// The LPIDs taken, in the order taken.
        lpids: Vec<u64>,
    },
    /// Just before the gate is released, at a restart or at the end. The
    /// thread holds the gate and no latch.
    GateReleased {
        /// Whether the operation has mutated.
        mutated: bool,
    },
    /// After a restart released the gate. The thread holds the kept pins and
    /// the reserved frames only. In a correct build `mutated` is false at
    /// every `Restart`; the event reports the flag as it is, so a restart
    /// after a mutation shows it (card A-4a-C).
    Restart {
        /// Why the operation restarted.
        cause: RestartCause,
        /// Whether the operation had mutated: false in a correct build.
        mutated: bool,
    },
    /// After the restart pinned what its cause needs, before the operation
    /// takes the gate again. The thread holds the kept pins, the reserved
    /// frames and the new pin; no latch, no gate.
    RestartPinned,
    /// A read, after releasing every latch and pin, before pinning the page
    /// `cold`, which it found not resident (§5.3, §5.4 "The load"). The
    /// thread holds nothing.
    ReaderRestart {
        /// The page the read is about to pin.
        cold: PageKey,
    },
    /// An insert's split plan, made (card A-4a-C, Work 4's L4 and Work 5,
    /// step 4): the decision whether it splits, on owned copies of the path,
    /// before its height check. The thread holds the gate and the path's
    /// latches, and nothing reserved.
    PlanReady {
        /// How many pages the split creates (§5.4's reservation term).
        new_pages: u32,
        /// Whether the root splits (§6.3).
        root_split: bool,
        /// The tree's height before the split: the leaf's depth.
        height: u32,
    },
    /// After a root split rewrote the root as an inner page with two
    /// children, under its own LPID (card A-4a-C, Work 4's L9; §6.3
    /// I-ROOT-STABLE). The thread holds the root's latch and the gate.
    RootSplit {
        /// The tree's height after the split.
        height_after: u32,
    },
    /// A pack step's plan, made (card A-4b, Work 5; §6.5): the decision
    /// between a merge, a redistribution and nothing, on owned copies of
    /// `P`, `L` and `R`, once per operation, after its last restart and
    /// before its first mutation. The thread holds the gate and `P`, `L`,
    /// `R` exclusively, in that order.
    PackReady {
        /// The parent `P`.
        parent: u64,
        /// The left page `L`.
        left: u64,
        /// The right page `R`.
        right: u64,
        /// What the step will do.
        outcome: PackOutcome,
    },
    /// An LPID was freed (card A-4b, Work 6; §4.2 "Freeing"; §5.6
    /// I-LINK-ATOMIC): after its entry was set to null, its frame freed and
    /// its bit set, in the operation that removed its last reference. The
    /// thread holds the gate and still the page's latch, which goes with the
    /// path.
    Freed {
        /// The LPID freed.
        lpid: u64,
    },
    /// Before a chain's build (card A-5-B; §6.7 "Building"), or before the
    /// free of the chain an entry named (card A-5-C; §6.7 "Freeing"): the
    /// cell that will name the new chain is placed, its first LPID still 0,
    /// or a delete's cell is gone, and everything else is released.
    /// The thread holds the gate and `leaf` exclusively.
    LeafOnly {
        /// The page that holds the entry's cell.
        leaf: u64,
    },
    /// After a chain's last page was written, before its first LPID goes into
    /// the cell (card A-5-B). The thread holds as for
    /// [`TreeEvent::LeafOnly`].
    ChainBuilt {
        /// The chain's first page.
        first: u64,
        /// The chain's page count.
        pages: u32,
    },
    /// A chain was freed.
    ChainFreed {
        /// Its first page.
        first: u64,
        /// Its page count.
        pages: u32,
    },
    /// After a root collapse copied the child's content into the root, under
    /// the root's own LPID, and freed the child (card A-4b, Work 8; §6.3
    /// I-ROOT-STABLE). The thread holds the root's latch and the gate.
    RootCollapsed {
        /// The child the root took its cells from, now freed.
        child: u64,
    },
    /// An operation read its tree's entry in the root table and is about to pin
    /// the root it names (card A-7b-N; §6.8 "Root names" (1)). The thread holds
    /// no latch; a writer holds the gate and what a restart kept.
    RootRead {
        /// The root's LPID.
        root: u64,
    },
    /// CreateTree put the new tree into the root table (card A-7b-B; §6.8):
    /// after its root page was initialised and its directory entry inserted.
    /// The thread holds the gate, the directory leaf and the new root, both
    /// exclusively.
    TreeNamed {
        /// The tree's id.
        id: u64,
        /// Its root's LPID.
        root: u64,
    },
}

/// Why a gated operation restarted (card A-4a-B, Work 1; card A-4a-C, Work
/// 1; `test-hooks` only).
#[cfg(feature = "test-hooks")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartCause {
    /// No frame could be taken without blocking where the caller may not
    /// block (§5.2, §5.3): the restart reserves one holding nothing.
    NoFrame,
    /// The MapLeaf at this index was not resident, or not made; the restart
    /// makes it and every other MapLeaf its retry needs resident (§5.6
    /// "Restart", S-STORE 7.28).
    NeedMapLeaf(u64),
    /// The held MapLeaf at this index, the first of those the allocator found
    /// left with no free LPID, is not pinned through the retry: the restart
    /// drops its pin before it pins another, then pins every MapLeaf its
    /// retry's plan needs (§5.6 "Restart").
    EmptiedMapLeaf(u64),
    /// The page, a child the latched path referenced, was not resident
    /// (§5.3: no I/O under an inner page's exclusive latch): the restart
    /// pins it holding nothing and keeps the pin (card A-4a-C).
    ColdPage(PageKey),
    /// The MapLeaf at this index, of a clean page the writer will dirty, was
    /// not resident (§5.6 "Restart", card S-MU): the restart pins it holding
    /// nothing and keeps the pin (card A-4a-C).
    ColdMapLeaf(u64),
}

/// A test hook of the tree: called with every [`TreeEvent`] the handle's
/// operations fire (card A-4a-B, Work 1; `test-hooks` only).
#[cfg(feature = "test-hooks")]
pub type TreeHook = Arc<dyn Fn(&TreeEvent) + Send + Sync>;

/// Where an operation's events go (card A-4a-B, Work 1): in a `test-hooks`
/// build the handle's hook, if it has one; without the feature an empty
/// marker, since [`TreeEvent`] does not exist and every firing is nothing.
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy)]
pub(crate) struct Events<'a>(pub(crate) Option<&'a TreeHook>);

/// Where an operation's events go, without the `test-hooks` feature: nothing.
#[cfg(not(feature = "test-hooks"))]
#[derive(Clone, Copy)]
pub(crate) struct Events<'a>(pub(crate) PhantomData<&'a ()>);

impl<'a> Events<'a> {
    /// No hook: a handle without one.
    #[cfg(feature = "test-hooks")]
    pub(crate) fn none() -> Self {
        Events(None)
    }

    /// No events, in a build without the `test-hooks` feature.
    #[cfg(not(feature = "test-hooks"))]
    pub(crate) fn none() -> Self {
        Events(PhantomData)
    }
}

/// Fire an event at `events` (card A-4a-B, Work 1). In a `test-hooks` build
/// the hook is called with the event, which is built here, when there is a
/// hook; without the feature the whole statement is nothing, the event's
/// construction included, since `TreeEvent` does not exist.
macro_rules! fire {
    ($events:expr, $($event:tt)*) => {{
        #[cfg(feature = "test-hooks")]
        if let Some(hook) = $events.0 {
            hook(&$crate::btree::TreeEvent::$($event)*);
        }
        #[cfg(not(feature = "test-hooks"))]
        let _ = $events;
    }};
}
pub(crate) use fire;

/// The cause an event reports for an allocation's restart (card A-4a-B, Work
/// 6's A3): the cause "names only what the event reports", the first MapLeaf
/// the allocator found emptied, if any, else the MapLeaf the retry will make
/// resident.
#[cfg(feature = "test-hooks")]
pub(crate) fn restart_cause(r: &crate::buf::AllocRestart) -> RestartCause {
    match r.emptied.first() {
        Some(first) => RestartCause::EmptiedMapLeaf(*first),
        None => RestartCause::NeedMapLeaf(r.leaf),
    }
}

impl<'p, H: File, P: Primitives> BTree<'p, H, P> {
    /// Make a tree and return its handle (S-STORE §6.8 "CreateTree", page
    /// half; §6.3): one gated operation takes an LPID through §5.6's
    /// allocation arm and makes an empty Leaf page there, born dirty at the
    /// gate's epoch. The root LPID is the one the operation allocated.
    ///
    /// The tree is recorded nowhere, so the caller keeps the root LPID
    /// ([`BTree::root`]): this is S-STORE §15's stand-in S5, a second tree made
    /// by a test-only call. The store's trees are [`Directory::create_tree`]'s.
    ///
    /// # Errors
    ///
    /// The first error of the operation, a lower layer's included, after
    /// [`Pool::fail_stop`] marked the store with it and released everything
    /// the operation held (§9.2); [`StoreError::Stopped`] once a failure was
    /// marked.
    pub fn create(pool: &'p Pool<H, P>) -> Result<Self, StoreError> {
        let root = alloc::create_root(pool, Events::none())?;
        Ok(Self::at(pool, root))
    }

    /// A handle on the tree whose root page is `root`: no I/O, no check that
    /// `root` names a Leaf page. A root that is not a tree page is `Corrupt`
    /// at the first read, and so is one that is null (§1) or has no map
    /// position (§3.1).
    pub fn at(pool: &'p Pool<H, P>, root: u64) -> Self {
        #[cfg(not(feature = "test-hooks"))]
        return BTree { pool, root };
        #[cfg(feature = "test-hooks")]
        return BTree {
            pool,
            root,
            hook: None,
        };
    }

    /// [`BTree::create`] with a hook that fires during the creation and stays
    /// on the handle (card A-4a-B, Work 1; `test-hooks` only).
    ///
    /// # Errors
    ///
    /// As [`BTree::create`].
    #[cfg(feature = "test-hooks")]
    pub fn create_with_hook(pool: &'p Pool<H, P>, hook: TreeHook) -> Result<Self, StoreError> {
        let root = alloc::create_root(pool, Events(Some(&hook)))?;
        Ok(Self::at(pool, root).with_hook(hook))
    }

    /// Keep `hook` on the handle: every later operation fired by it reports to
    /// the hook (card A-4a-B, Work 1; `test-hooks` only).
    #[cfg(feature = "test-hooks")]
    pub fn with_hook(mut self, hook: TreeHook) -> Self {
        self.hook = Some(hook);
        self
    }

    /// The events of the handle's operations.
    #[cfg(feature = "test-hooks")]
    fn events(&self) -> Events<'_> {
        Events(self.hook.as_ref())
    }

    /// The events of the handle's operations: none, without the feature.
    #[cfg(not(feature = "test-hooks"))]
    fn events(&self) -> Events<'_> {
        Events::none()
    }

    /// The root's LPID, fixed at creation (§6.3).
    pub fn root(&self) -> u64 {
        self.root
    }

    /// The root as an operation names it.
    fn fixed(&self) -> Root<'static, P> {
        Root::Fixed(self.root)
    }

    /// The entry check of every call (the fail-stop table): on a marked store
    /// every call answers `Stopped`, before anything is touched (§9.2 item 2).
    fn entry(&self) -> Result<(), StoreError> {
        self.pool.poison().check()
    }

    /// The entry value of the exact entry key `key` (S-STORE §6.1: keys are
    /// memcmp-ordered byte strings), or `None` when the tree holds no entry
    /// with that key. A client read: it holds no gate, and its errors do not
    /// poison the store (§9.2 "Client reads never poison").
    ///
    /// # Errors
    ///
    /// [`StoreError::Corrupt`] (XX001) for a page that fails to decode or a
    /// referenced LPID a pin finds unmapped; [`StoreError::Env`] (58030) for a
    /// failed read; [`StoreError::HeightBound`] (53200) for a tree taller than
    /// the pool's height bound (§5.4); [`StoreError::Stopped`] once a failure
    /// was marked.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        let out = self
            .entry()
            .and_then(|()| read::get(self.pool, self.fixed(), key, self.events()))
            .and_then(|found| found.fixed(self.pool));
        match out {
            Ok(found) => Ok(found),
            Err(e) => Err(read::read_error(self.pool, e)),
        }
    }

    /// The first entry whose key is at or after `from`, any byte string, as
    /// `(key, value)`, or `None` when the tree holds none (S-STORE §6.6: "reach
    /// the next leaf by re-descent"). A client read, as [`BTree::get`].
    ///
    /// # Errors
    ///
    /// As [`BTree::get`].
    pub fn seek_ge(&self, from: &[u8]) -> Result<Option<EntryPair>, StoreError> {
        let out = self
            .entry()
            .and_then(|()| read::seek_ge(self.pool, self.fixed(), from, self.events()))
            .and_then(|found| found.fixed(self.pool));
        match out {
            Ok(found) => Ok(found),
            Err(e) => Err(read::read_error(self.pool, e)),
        }
    }

    /// The data of the overflow chain that `value`, an entry value
    /// [`BTree::get`] or [`BTree::seek_ge`] answered, names (S-STORE §6.7
    /// "Reading without the leaf latch"; §7.3, tags 4, 5 and 8). A client
    /// read, as [`BTree::get`]: it holds one page's pin and latch at a time,
    /// nothing between two pages, and no gate.
    ///
    /// The caller holds, from before it read `value` until this returns, the
    /// registration of the snapshot `S ≥ W` that reads the entry: that alone
    /// keeps the chain from being freed (§6.7, I-GC-READEQ), and the store
    /// cannot check it. Without it a page that was freed, or that another
    /// value's chain has taken since, is XX001.
    ///
    /// # Errors
    ///
    /// [`StoreError::Corrupt`] (XX001) for a value that does not decode, and
    /// for a chain that is not whole: a page unmapped, freed or of another
    /// kind or id, or one whose fields are not those the value's reference
    /// gives;
    /// [`StoreError::Env`] (58030) for a failed read;
    /// [`StoreError::OutOfMemory`] (53200) when the data does not fit in
    /// memory; [`StoreError::Invalid`] (XX000), which poisons the store
    /// (§9.2), for a value that names no chain: ask
    /// [`ValueView::holds_chain`](crate::entry::ValueView::holds_chain)
    /// first; [`StoreError::Stopped`] once a failure was marked.
    pub fn read_chain(&self, value: &[u8]) -> Result<Vec<u8>, StoreError> {
        Self::chain_data(self.pool, value)
    }

    /// [`BTree::read_chain`], which needs no root.
    fn chain_data(pool: &Pool<H, P>, value: &[u8]) -> Result<Vec<u8>, StoreError> {
        pool.poison()
            .check()
            .and_then(|()| match chain::of(value)? {
                Some(chain) => chain::data(pool, chain),
                None => Err(pool.raise_own(StoreError::Invalid(
                    "read_chain: the entry value names no overflow chain".into(),
                ))),
            })
            .map_err(|e| read::read_error(pool, e))
    }

    /// Put one entry into the tree (card A-4a-C, Work 1; S-STORE §9.1 "one
    /// entry insert", §6.2, §6.4): `key` is an entry key (§7.2), `value` an
    /// entry value (§7.3), and `w` the watermark the leaf's page-local prune
    /// uses before a split (§10.1, §10.3; 0 prunes nothing), which the caller
    /// vouches for as §10.1 asks. A gated operation (§5.6): the writer
    /// descends with exclusive latch coupling, restarts before its first
    /// mutation for a cold page, a cold MapLeaf, a frame or its allocation,
    /// and then either inserts in place, prunes and inserts in one page
    /// mutation, or splits, the root under its own LPID (§6.3). An entry the
    /// tree already holds with the same value changes nothing.
    ///
    /// `value` is the logical value, whatever its length. Past `V_INLINE` of
    /// the pool's page size the tree stores its data in an overflow chain,
    /// which it builds in the same gated operation, and tag 0, 2 or 6 becomes
    /// 4, 5 or 8 (§6.7, §7.3; card A-5-B); [`BTree::read_chain`] gives the
    /// data back. The build holds the leaf's latch and the gate for the
    /// chain's length.
    ///
    /// # Errors
    ///
    /// The first error of the operation, a lower layer's included, after
    /// [`Pool::fail_stop`] marked the store with it and released everything
    /// the operation held (§9.2); [`StoreError::Corrupt`] for a tree page
    /// that fails to decode, a referenced LPID a pin finds unmapped, a page
    /// of the entry's chain that is wrong, an entry the tree holds with a
    /// different value, its chain's data included (§9.1), or a frame that
    /// holds a live page under an LPID the allocator called free;
    /// [`StoreError::HeightBound`] for a descent or a root split past the
    /// pool's height bound (§5.4); [`StoreError::Invalid`] for an entry key
    /// past `K_MAX` or an entry `entry::validate_entry` refuses, one whose
    /// value names a chain among them, each an engine invariant violation
    /// since "Apply never sees it" (§3.2), raised before the gate;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn insert(&self, key: &[u8], value: &[u8], w: u64) -> Result<Inserted, StoreError> {
        inserted(self.put(key, value, w, Over::Nothing)?)
    }

    /// Insert or replace one entry in one gated operation (card A-5-C;
    /// S-STORE §6.7, §9.1): [`BTree::insert`], and what [`Over`] says of an
    /// entry that is there already. The chain a replaced entry named is freed
    /// before the new one is built. A chain is compared under
    /// [`Over::Nothing`] only; the others replace it.
    ///
    /// # Errors
    ///
    /// As [`BTree::insert`]; an entry with a different value is one under
    /// [`Over::Nothing`] only.
    pub fn put(&self, key: &[u8], value: &[u8], w: u64, over: Over<'_>) -> Result<Put, StoreError> {
        write::insert(
            self.pool,
            self.fixed(),
            (key, value),
            w,
            over,
            false,
            self.events(),
        )?
        .fixed(self.pool)
    }

    /// Remove one entry from the tree (card A-4b, Work 7; S-STORE §6.1,
    /// §6.2, §6.5 "Who calls pack"): `key` is an entry key (§7.2). A gated
    /// operation (§5.6): the writer descends with exclusive latch coupling
    /// under `delete`'s rule, which keeps the leaf's parent unless the leaf
    /// cannot fall under `U/4` from one removal, restarts before its first
    /// mutation for a cold page, a cold neighbour or a cold MapLeaf, and
    /// removes the cell from the leaf. When the removal leaves the leaf under
    /// `U/4` and the parent is held, the leaf is packed with its right
    /// neighbour, or its left one when it is the rightmost child, in the same
    /// operation (§6.5): a merge frees the merged-away page's LPID (§4.2),
    /// and a merge that leaves the root one child collapses the root under
    /// its own LPID (§6.3). An entry the tree does not hold changes nothing.
    /// A delete allocates nothing: no frame is reserved and no LPID is
    /// taken. An entry with an overflow chain is removed with its chain,
    /// under the leaf's latch alone, and its leaf is not packed (§6.7
    /// "Freeing"; card A-5-C).
    ///
    /// A delete may run several gated operations (card A-4b-B, Work 5;
    /// §6.5 "Who calls pack", inner pages: those "whose `used` falls below
    /// `U/4` after a pack removed a child are packed under their parent, by
    /// a **re-descent** that latches the parent first"): when its pack
    /// merged, and so removed a child from the leaf's parent, each inner
    /// page the merge left under `U/4` is packed under its own parent in a
    /// gated operation of its own, one per level from the leaf's parent up,
    /// each by a fresh descent, until a level names the root, a page is not
    /// under `U/4`, or it is its parent's only child (SF-5). Every restart
    /// of every operation comes before that operation's first mutation.
    ///
    /// # Errors
    ///
    /// The first error of any of its operations, a lower layer's included,
    /// after [`Pool::fail_stop`] marked the store with it and released
    /// everything the operation held (§9.2); [`StoreError::Corrupt`] for a
    /// tree page that fails to decode or a cell that names a page it may not
    /// (§5.3 "A child that damage names");
    /// [`StoreError::HeightBound`] for a descent past the pool's height
    /// bound (§5.4); [`StoreError::Invalid`] for an entry key past `K_MAX`,
    /// an engine invariant violation since "Apply never sees it" (§3.2),
    /// raised before the gate; [`StoreError::Stopped`] once a failure was
    /// marked.
    pub fn delete(&self, key: &[u8]) -> Result<Deleted, StoreError> {
        delete::delete(self.pool, self.fixed(), key, None, self.events())?.fixed(self.pool)
    }

    /// [`BTree::delete`] if the entry's value is exactly `was`, as `get`
    /// answered it (C-T0 v8 §2.4, S-STORE §10.4: a settle or a chain's
    /// delete is conditional on the entry's identity); else `Absent`, and
    /// nothing changed.
    ///
    /// # Errors
    ///
    /// As [`BTree::delete`].
    pub fn delete_same(&self, key: &[u8], was: &[u8]) -> Result<Deleted, StoreError> {
        delete::delete(self.pool, self.fixed(), key, Some(was), self.events())?.fixed(self.pool)
    }

    /// One step of §10.4's sweep (card A-4b-B, Work 4; S-STORE §10.4 "Per
    /// step", steps 1–5, `finish`, "The junction walk" and "After the
    /// cascade"; §6.5's "Parent-overflow skip"): **one gated operation**
    /// (§5.6), which a leaf step takes from the gate's acquisition through a
    /// fresh descent (exclusive latch coupling, the whole path), the
    /// rule's marks through `gc`, the deletion of the marked cells and the
    /// pack of the leaf with its right sibling, and a cascade step through
    /// a fresh descent to the page its [`Cascade`] names, its `finish` or
    /// its junction walk. `pos` is the token's traversal half and is changed
    /// only once the operation has ended: a restart (§5.6, for a cold page
    /// or a cold MapLeaf) or an error leaves it as it was. A call whose
    /// position is "tree end" with no cascade under way answers
    /// [`Swept::Done`] and takes no gate.
    ///
    /// **At most one sweep per tree at a time** (§10.4 "Concurrency"): the
    /// caller's, as is when sweeps run (card B-3). A leaf step's pack may
    /// leave the root one child, which the cascade collapses later; a tree
    /// so, between two calls, is legal (§6.3).
    ///
    /// # Errors
    ///
    /// The first error of the operation, a lower layer's included, after
    /// [`Pool::fail_stop`] marked the store with it and released everything
    /// the operation held (§9.2); [`StoreError::Corrupt`] for a tree page
    /// that fails to decode or a cell that names a page it may not (§5.3 "A
    /// child that damage names");
    /// [`StoreError::HeightBound`] (no mark: below) for a descent past the pool's height
    /// bound (§5.4); [`StoreError::Invalid`] (XX000, before the gate) for a
    /// token whose cascade names level 1 or none, and, inside, for
    /// [`Marks`] with an index past its list, a list not ascending or a mark
    /// on an entry that holds an overflow chain (§10.4 "Chains first");
    /// [`StoreError::Stopped`] once a failure was marked.
    ///
    /// One error marks nothing: [`StoreError::HeightBound`] for a descent
    /// past the pool's height bound (§5.4). The step's descent precedes its
    /// first mutation, so it "has changed nothing: it releases its latches,
    /// pins and the gate and ends without the mark" (§9.2 "A tree too tall
    /// for a background step"): the error is answered as it is and the token
    /// keeps its resume position, for the caller's job to skip the tree
    /// (card B-3).
    pub fn sweep_step(&self, pos: &mut SweepPos, gc: &mut dyn GcStep) -> Result<Swept, StoreError> {
        sweep::step(self.pool, self.fixed(), pos, gc, self.events())?.fixed(self.pool)
    }

    /// [`Self::insert`] with W4's safety test reporting every child safe
    /// (card A-4a-C, Work 1; the seed's X-0-F1-F1 hook): each ancestor's
    /// latch is released as soon as its child is latched, the exact shape of
    /// the COUPLING-EARLY-RELEASE and G-SAFE-LAX mutants, so a split of a
    /// non-root leaf reaches the plan with no retained parent, which is an
    /// engine invariant violation (XX000, T-COUPLING) that poisons the store;
    /// the tree is then left as a failed insert leaves it. Never call outside
    /// tests. The `test-hooks` feature never reaches crates outside this
    /// workspace, nor any normal (non-test) build; no workspace crate other
    /// than nucleus-store may reference it.
    ///
    /// # Errors
    ///
    /// As [`Self::insert`].
    #[cfg(feature = "test-hooks")]
    pub fn insert_early_release(
        &self,
        key: &[u8],
        value: &[u8],
        w: u64,
    ) -> Result<Inserted, StoreError> {
        let put = write::insert(
            self.pool,
            self.fixed(),
            (key, value),
            w,
            Over::Nothing,
            true,
            self.events(),
        )?;
        inserted(put.fixed(self.pool)?)
    }

    /// One pack step on the tree, for a test (card A-4b, Work 5; `test-hooks`
    /// only; S-STORE §6.5): one gated operation descends toward `key` with
    /// every page of its path latched and stops at depth `left_depth` (the
    /// root is depth 1), and packs that page `L`, a leaf or an inner page,
    /// with `P`, its parent, and `R`, `P`'s child after `L`, as [`Self::delete`]
    /// packs a leaf: the plan on owned copies, then its application, with
    /// no removal of the test's own. It answers the outcome, and reaches
    /// `Full`, `Skipped`, an inner pack and a left page of any size, which
    /// `delete` cannot reach on its own; it is S-STORE §15's stand-in S3 for
    /// §10.4's traversal, which card A-4b-B builds. Never call outside tests.
    /// The `test-hooks` feature never reaches crates outside this workspace,
    /// nor any normal (non-test) build; no workspace crate other than
    /// nucleus-store may reference it.
    ///
    /// # Errors
    ///
    /// As [`Self::delete`]; and [`StoreError::Invalid`] (XX000, through
    /// [`Pool::fail_stop`]) for `left_depth < 2`, before the gate, since a
    /// left page needs a parent above it; for a descent that met a leaf
    /// above `left_depth`; and for an `L` that is `P`'s right-most child,
    /// which has no right neighbour (§6.5: "`R` immediately right of `L`").
    #[cfg(feature = "test-hooks")]
    pub fn pack_for_tests(&self, key: &[u8], left_depth: u32) -> Result<PackOutcome, StoreError> {
        pack::for_tests(self.pool, self.fixed(), key, left_depth, self.events())?.fixed(self.pool)
    }

    /// Validate the whole tree and return its shape (card A-4a-B, Work 7; the
    /// seed's `check`, ported): I-TREE's bounds end to end, strictly ascending
    /// keys, every page reachable exactly once, all leaves at one depth, no
    /// null child, every page a Leaf or an Inner page named by its own
    /// LPID, every entry decodable (§7.2, §7.3), every overflow chain whole
    /// and its pages its own (§6.7) and no depth past the pool's height bound
    /// (§5.4).
    ///
    /// Call it quiescently: it holds one page latch at a time and reads one
    /// page after another, so under concurrency it may see a torn multi-page
    /// view even when both interleavings are legal. It is a client read:
    /// device damage gives `Err`, never poison (§9.2).
    ///
    /// # Errors
    ///
    /// A description of the first violation found, or of the error a page's
    /// read gave.
    pub fn check(&self) -> Result<TreeStats, String> {
        let out = self
            .entry()
            .and_then(|()| check::walk(self.pool, self.root, check::Entries::Versioned(true)));
        match out {
            Ok((stats, _)) => Ok(stats),
            Err(e) => Err(read::read_error(self.pool, e).to_string()),
        }
    }

    /// The LPIDs of every page reachable from the root, the pages of overflow
    /// chains included (§6.7; card A-5), ascending: the walk of
    /// [`BTree::check`] without its rules. A client read, as [`BTree::get`].
    ///
    /// # Errors
    ///
    /// As [`BTree::get`], and [`StoreError::Corrupt`] for a page that is not
    /// a tree page or is reachable more than once, for an entry value that
    /// does not decode, and for a chain that is not whole.
    pub fn pages(&self) -> Result<Vec<u64>, StoreError> {
        self.entry()
            .and_then(|()| check::walk(self.pool, self.root, check::Entries::Versioned(false)))
            .map(|(_, pages)| pages)
            .map_err(|e| read::read_error(self.pool, e))
    }
}

impl<H: File, P: Primitives> fmt::Debug for BTree<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BTree")
            .field("pool", self.pool)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

/// A put over nothing, as [`BTree::insert`] answers it.
fn inserted(put: Put) -> Result<Inserted, StoreError> {
    match put {
        Put::New => Ok(Inserted::New),
        Put::Identical => Ok(Inserted::Identical),
        Put::Replaced | Put::Changed => {
            Err(op::internal("an insert over nothing replaced an entry"))
        }
    }
}
