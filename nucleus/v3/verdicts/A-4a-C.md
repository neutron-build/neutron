Card: A-4a-C
Class: impl
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (max)
Gate-session: claude-code session c8059adf-cd76-46b5-8211-54b4d02a74f5 (T3 Code review sub-agent, the P gate for A-4a-C, tier R, effort max with the systematic sweep; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, the GLM 5.4 runner attempts nor any earlier verdict, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 64b2d8f3176c616e5f286b201caa82cf88b572dd
Mutants: card rows 1-28, each on its own fresh extract, named binaries, all caught: SPLIT-OFF-BY-ONE -> tree_model_exact, split_orders_exhaustive; SEP-NOT-UPDATED (card form, non-root parent) -> row_i_root_stable only, tree_model_exact passes (A-4a-C-F3); ROOT-MOVES (inner and leaf forms) -> row_i_root_stable; SPLIT-RESERVE-AFTER-PRUNE -> t_split_reserve_order (Restart with mutated: true; guard left in: XX000); ALLOC-READ-UNDER-P -> t_split_reserve_order (probe false); SPLIT-RESERVE-ALWAYS -> t_split_reserve_order_marks_fit; DIRTY-MAPLEAF-UNDER-P -> t_split_reserve_order dirty variant (probe false); ALLOC-RETRY-LOWEST -> t_alloc_restart_progress; ALLOC-NEW-MAPLEAF-IN-PLACE -> t_alloc_restart_progress_no_free (probe false at CreateReady; t_split_reserve_order then self-deadlocks, inherent); DIRTY-MAPLEAF-PIN-DROPPED -> t_alloc_restart_progress_dirty (4 restarts); HEIGHT-SPLIT-UNCHECKED -> t_height_bound; HEIGHT-DESCENT-UNCHECKED -> t_height_bound_lowered; CREATE-WAIT-UNDER-MAPLEAF -> split_waits_for_load_unlatched; G4-TREE-KMAX-PLUS1 -> tree_size_checks_every_page_size; G-ERR-AS-ROOT -> split_without_retained_ancestor_refused; COUPLING-EARLY-RELEASE, LEAF-SAFE-INNER-COST -> tree_model_exact; SEP-NOT-SHORTEST -> split_separator_shortest, split_orders_exhaustive; SPLIT-IGNORES-GROUPS -> split_prefers_group_boundary, split_orders_exhaustive; RESERVE-OVER, ROOT-RESERVE-ONE -> tree_model_exact, split_boundaries_every_page_size; PRUNE-NOT-APPLIED -> split_boundaries_every_page_size, t_split_reserve_order; DUP-OVERWRITES (card form), INSERT-ERR-NO-POISON, POISON-AFTER-RELEASE -> insert_existing_key; VALIDATE-OFF -> insert_validates_entries; MUTATE-OLD-EPOCH -> mutation_takes_current_epoch; DIRTY-MAPLEAF-UNPINNED -> t_split_reserve_order dirty variant (XX000) | follow-up probes, all six binaries: SP10, SP11, SG30, SG31, SG68, reader G03 UNCAUGHT; OWN-3 -> split_separator_shortest (+4); O1-RESTARTPINNED-FIRST -> btree_create hangs (rc 124) | own and sweep: 62 edits over write.rs, plan.rs and op.rs's new arms (G01-G62): 26 caught; 1 caught only as a hang (G11 RESTART-PATH-KEPT, an inherent self-deadlock); 35 survive: 14 -> A-4a-C-F2 (G02 G03 G04 G05 G27 G28 G29 G30 G31 G42 G47 G48 G53 G61), 11 -> A-4a-C-F3 (G01 G12 G13 G14 G15 G16 G18 G19 G44 G59 G60), 8 equivalent (G09 G22 G23 G46 G50 G51 G54 G56), 2 NIT (G38 G55) | detectors: D1 (a leaf at depth 3) -> row_i_root_stable only; D2 (a non-root parent takes a non-right-most child's split) UNCAUGHT everywhere
Followups: A-4a-C-F1, A-4a-C-F2, A-4a-C-F3

## Verdict in brief

**REWORK** on `64b2d8f3176c616e5f286b201caa82cf88b572dd`, for three defects (R1–R3 below). The rest of the card is sound:

- the scaffold's fresh gate passes on the tip (`GATE EXIT=0`);
- the trial merge with the current scaffold `c4bc6013` is clean, and the card's tests pass on it (see "The trial merge");
- all 28 card mutant rows are caught. Row 2 is caught by `row_i_root_stable`, not by `tree_model_exact` as the card requires;
- the plan, the leaf step and the split's execution match Work 3–5 and the S-STORE sentences they cite.

The defects:

- **R1 (engine).** `Op::restart` releases the gate before the writer's latched path (`op.rs:357-364`). `GateReleased` fires while T1 still holds the path's exclusive latches, the gate is then dropped, and only then the path. This breaks §5.6 "Acquisition" ("releases it after its last latch"), op.rs's own release-order invariant ("the gate last", `op.rs:5-15`) and `TreeEvent::GateReleased`'s documented hold, "The thread holds the gate and no latch" (`mod.rs:325-326`). Probe A shows it.
- **R2 (engine).** W4 runs `page::is_safe(&page)?` while the child's `HeldPage` is still a local (`write.rs:246-251`). A child whose B+tree header `is_safe` refuses therefore releases its latch and pin before `fail_stop` marks the store. This breaks §9.2 item 1 ("makes [the mark] before it releases its first latch, the gate or a pin") and op.rs's invariant "A guard the operation holds is never a local when an error can arise" (`op.rs:12-14`). Probe B shows it.
- **R3 (test).** `split_boundaries_every_page_size` puts the new cell only at the last position of its leaf. Work 6 pins "the new cell at the first, middle and last position of its leaf" for all four families. The test's own doc narrows this to "the last position", and RESULT does not report it as a judgment call.

None of the three needs a spec change. R1 and R2 are a few lines each, and each wants a pinning test (see R1–R3 below).

## The gate run

The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through the shallow `--no-local` clone. The clone printed scaffold `c4bc60139b91a30dc64b83e8952c8a6b78a3127a`, and neither file failed to extract. The run used `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-A-4a-C`, from 07:16:59 to 07:33:28. Host load was 7–39 on 16 CPUs, because other gates were running.

```
fresh-gate: commit 64b2d8f3176c616e5f286b201caa82cf88b572dd
fresh-gate: base c4bc60139b91a30dc64b83e8952c8a6b78a3127a
fresh-gate: checks passed (5110 files hashed in 2.75 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
STEP api-surface EXIT=0
GATE EXIT=0
```

- The literal last line was `GATE EXIT=0`, and the wrapper's exit code was 0.
- stderr was empty.
- No known load row (FAST-TRACK §3), zombie row or SIGTERM appeared, so nothing was re-run.
- The extract was removed afterwards.
- This was the card's only full `gate.sh` run, since the runner deferred it.

The card has no `## Host smoke` section, so there was nothing to run on the host.

## Scope, limits, Work 0

**Scope.** `git diff 9471e3ec 64b2d8f3 --stat` lists 9 files, all on Touch only:
- `src/btree/{mod,op,plan,write}.rs`;
- `src/lib.rs`;
- `tests/btree_support/mod.rs`;
- `tests/btree_{split,model,spec}.rs`.

**Limits.**
- Limit 1: `src/btree/` holds exactly its five files plus `write.rs` and `plan.rs`, and `read.rs`, `alloc.rs` and `check.rs` are unchanged.
- The diff adds no `allow`.
- The engine files have no `unsafe`, `unwrap`, `expect`, `panic!` or TODO.
- Every new pub item is documented, and the gate's clippy run passes.
- Limit 2 holds: lib.rs's Work 9 bullet and seed-status line match the card's text. `validate_entry` refuses every chain-holding tag, so "tags 4, 5 and 8 … refused at insert" is true.

**Work 0(a).** The Base's S-STORE is draft 7.27. I word-diffed 7.25 against 7.27, using the A-4a-B gate's saved diff. The changed passages are:
- §5.4: the background-job exception to 53200's mark, the pool-floor variant's text, and `t_height_bound` (c);
- §5.6 "Reserve";
- §9.2: the background-job clause, and "A restart is no failure";
- S1 and S3, for A-3c-C's list and step 2;
- §15.1 rows of other cards.

None of these changes a rule this card builds:
- An insert's 53200 still poisons the store.
- The writer's restart makes no mark: it is `Progress::Retry`, never an error value.
- The S1 fixtures here flip once per store.
- This card's own §15.1 rows are byte-identical.

The literal STOP condition is met, because some listed sections changed. As at A-4a-B's gate, which cleared the same diff, I clear it: no rule this card builds changed.

**Work 0(b).** Every C1–C6 item the code calls exists on the Base with the signature it is called with: the tip builds, and the gate's clippy and test steps pass. RESULT item 1 binds each one by path and line. The `buf` items are A-4a-B's B1–B12, unchanged.

## Correctness review

I read `write.rs`, `plan.rs` and `op.rs`'s new arms against Work 1–5 and the sentences they cite.

**W1–W5.**
- W1 runs `Poison::check`, then the size and validity checks (`entry_checks`), each through `fail_stop(err, ())` before the gate.
- W2 takes the gate, `e` and `h_max`.
- W3 and W4 pin with `pin_resident` only, and restart with `ColdPage` holding nothing (§5.3).
- W4 checks the depth before the child's pin (§5.4), refuses LPID 0, latches the child before it releases any ancestor, and releases ancestors only past `page::is_safe` (§6.2).

**L1–L11.**
- L1: an equal value answers `Identical` with no mutation; a different value is `Corrupt` through `fail_stop` (§9.1).
- L2 and L3 run on owned copies. The marks come from `prune::marks(cells, w)`, and the fit test counts the marked cells as gone (§6.4 "Atomicity").
- L4: the plan, then `PlanReady`, then the height check (`root_split && height >= h_max`, §5.4).
- L5 pins the MapLeafs of the clean pages it will dirty: the leaf, every level of the plan, and the root when it splits. It drops kept pins no planned page needs, and restarts with `ColdMapLeaf` for a cold one (§5.6, S-MU; OP-C3).
- L6 uses `try_reserve_with(Hold::gated_latched)` only, and restarts with `NoFrame` (§5.3).
- L7 allocates once; `Taken` is the first mutation (§5.6).
- L8 (1) creates in reserved frames. `Exists` is `Corrupt`. `Loading` waits with `wait_settled`, holding the tree's latches and no map latch (§5.4 "The load").
- L8 (2) applies the marks, highest slot first.
- L8 (3) runs bottom-up with the LPIDs in order. Every separator is checked against the plan's, and a drift is `Internal`.
- L9 keeps the root's LPID and header identity: the root's content goes into A and B, and `inner_rebuild` rewrites the root, which turns a leaf root into an Inner page under the same `id` (§6.3).
- L10: `mutate` marks the page dirty at `e` and fires `FirstMutation` once.
- L11: `finish` releases in field order and the gate last.

**The plan.**
- `leaf_point` matches Work 5.1: byte-balanced, ties to the left, and the window `[⌈T/3⌉, ⌊2T/3⌋]` with P-SPLIT's room on both halves.
- `separator_change` is the seed's `propagate_split` change, run on a copy at the plan and on the page at the execution.
- The cascade stops at the first page `inner_rebuild` accepts. It splits the root only when the root is the top page (depth 1); a cascade past a non-root top page is the T-COUPLING `Internal`.
- `new_pages` is the non-root splits plus two for the root, so the reservation is exact (OP-C2).
- `PlanReady` precedes the height check.

**Fail-stop and holds.** I read every error path of `insert` for a release between an error's creation and `fail_stop`, a restart after `mutated`, a read or a creation under an inner latch, a wait for a load holding a map latch, and a misstated `Hold`. Apart from R1 and R2, every path conforms:
- The restart guard refuses a restart after `mutated`.
- No restart is reachable after L7.
- No path reads or creates a page under an inner latch. Creation uses reserved frames under the allocation's pins.
- `wait_settled` holds no map latch.
- L6's `Hold::gated_latched` and the restart's `Hold::nothing()` match what the thread holds.

The same local-guard pattern as R2 appears in L8 (1): `page::init_body(&mut made, ..)?` runs with `made` a local. `init_body` fails only for a page length outside `PAGE_SIZES`, which no pool frame has, so this case is unreachable. The rework should fix it with R2.

**Probes** (scratch test files in a fresh extract, never committed).
- **Probe A.** A leaf root with four maximum cells, three pads, `next_lpid` 5 under MapLeaf 1, then `evict_all` and the root reloaded. A tree hook pins the root at every `GateReleased` and calls `probe`. The output was `gate_released_probes=[(false, Ok(false)), (true, Ok(true))]`. At the restart's `GateReleased {mutated: false}`, T1 still holds the root's exclusive latch; at the end, it holds none.
- **Probe B.** A root over leaves `a` and `b`. `b`'s B+tree header bytes 26..28 are set through `rewrite`. A pool hook records `poison.class()` at the first `Unpinned` of `b` after its `Pinned`. The output was `insert=Err(Corrupt("B+tree header bytes 26..28 are not 0")) class_at_first_unpin_of_child=Some(None) final=Some(DataCorrupted)`. The mark came after the child's release.

R1 is harmless in this card's own tests. The window is a few instructions, T1 waits on nothing inside it, and S1's flip latches no page at all: `gate_exclusive`, `map_shape`, `record_image_root` and `advance_epoch` take only the gate's mutex, the map's node list and the image list. But it breaks the event contract that A-4a-E's harness forms will pause on, and the release order §5.6 states.

**Threaded tests.** I checked `t_split_reserve_order` (all three variants), `t_alloc_restart_progress_no_free` and `split_waits_for_load_unlatched`:
- Each pause holds what its comment and the event table say.
- The controller only pins resident pages, `probe`s them, and calls `fail_stop` on a false probe so that every wait ends.
- Each test records, releases (`release_all`), joins, and only then asserts.
- `Ctl::spawn` and `buf_support::spawn` send `Done` on drop, so no script waits on a thread that ended.

**S1 (Limit 4).** In `t_split_reserve_order` and `mutation_takes_current_epoch`, the flip is followed only by the insert under test, in a pool with spare frames:
- `t_split_reserve_order` uses 136 frames.
- `mutation_takes_current_epoch` asserts `resident == 2` after its insert.
- No fixture evicts, frees or sets an entry after a flip.

**Oracles.** No test calls `plan.rs` (it is `pub(crate)`), `prune::marks`, `shortest_separator` or `leaf_split_at`.
- `tree_model_exact`'s oracle is a `BTreeMap`.
- The split tests carry their own `separates`, `shortest`, `same_group`, `split_point` and `inner_point`.

## Pre-existing: A-3c's allocator against §5.6's restart bound (A-4a-C-F1)

`t_split_reserve_order`'s parent-split variant asserts the restarts `[NeedMapLeaf(4), EmptiedMapLeaf(4)]`: two restarts for one 3-LPID allocation, with no concurrent allocation and no change to the path. §5.6 "Restart" says: "with no concurrent allocation and no change to its path, an allocation restarts at most once in all".

The second restart comes from A-3c's allocator. `buf/lpids.rs` `plan()` L1 counts the LPIDs from `next_lpid` on as free only under a held MapLeaf that covers `next_lpid`; its comment reads "a held MapLeaf that starts past `next_lpid` has no candidate, so L2 has already answered". A-3c's card pinned that reading, at `cards/A-3c.local.md:155`. The spec's sentence is wider: "under a pinned new MapLeaf, the LPIDs from `next_lpid` on count as free".

In this fixture:
- `next_lpid` is 15, under MapLeaf 3.
- The split takes 15, 16 and 17. MapLeaf 4 is the empty one that S3 made "as A-4a's restart will make it".
- Under the spec's reading, the retry holding MapLeaf 4 takes 16–18, after one restart.
- Under A-3c's reading, MapLeaf 4 has no candidate, so it is "emptied" and a second restart follows.

The real engine meets the same case whenever a split's LPIDs straddle from `next_lpid`'s MapLeaf into one that a restart creates.

This is not this card's defect. `buf/` is outside Touch only, and the worker reported the behaviour as a judgment call. But the variant's exact cause list, and its `before + 3` LPID count, pin the reading that the bound contradicts. I do not resolve it here: a spec reading belongs to P or the owner. The variant must change with whatever ruling is made.

## The follow-ups this gate was asked to check

A-4a-C's card names none of the three follow-ups, and its Touch only list excludes `tests/btree_create.rs`, `tests/page_format.rs` and `tests/prune_marks.rs`. I ran each item's kill mutant against every btree binary of this card's code, so that A-4a-C's own tests could close an item if they happened to cover it.

- **A-4a-F1: partly delivered.**
  - (a) **Not delivered.** SP10 (marks: key decode passes through) and SP11 (value decode passes through) survive all six btree binaries.
  - (b) **Not delivered.** SG30 (`leaf_split_at` refuses `m = n − 1`) and SG31 (refuses `m = 1`) survive. They are unreachable through the tree, not only untested. A split runs only when the cells plus the new one pass `U`, and each cell costs at most `Q = ⌊U/4⌋`, so neither the byte-balanced point nor any point in the window can be 1 or `n − 1`. Random cost vectors at 4, 8 and 64 KiB, 200,000 each, found none. Only a direct `page_format` test can close (b).
  - (c) **Delivered; this gate closes it.** OWN-3 (the separator from the first left cell) is caught by `split_separator_shortest`, `split_prefers_group_boundary`, `tree_model_exact`, `t_height_bound` and `t_height_bound_lowered`: through the plan/apply separator check, and through the split tests' own `separates` oracle.
  - (d) **Not delivered.** SG68 (`compact` admits one byte of overlap) survives.
  - (a), (b) and (d) stay open under A-4a-F1, for the next card that edits `tests/page_format.rs` and `tests/prune_marks.rs`, as A-4a's verdict routes them.
- **A-4a-B-F2: not delivered.** G03 READER-PARENT-EARLY-RELEASE (R3 releases the parent before it latches the child) survives all six binaries. No test of this card races a reader against a split. It stays open, and A-4a-E is its natural home.
- **A-4a-B-F3: not delivered.** `btree_create.rs` is unchanged, so `restart_drops_emptied_mapleaf`'s script is as A-4a-B left it. With O1-RESTARTPINNED-FIRST (`RestartPinned` fired before `Restart`) applied to this card's `op.rs`, the `--test btree_create` binary still hangs: it was killed at the harness's 900 s timeout with `rc=124`. It stays open.

## The trial merge with `c4bc6013`

I cloned `neutron-v3` with `--no-local` into scratch, checked out `64b2d8f3` and ran `git merge --no-ff c4bc6013`. The merge is textually clean: the scratch merge commit is `a940a31d`. The scaffold side changes:
- `buf/` (A-3c-C-B's reserve and step 2);
- `lib.rs`, which merged cleanly;
- tests and verdicts.

It leaves `docs/S-STORE.md` unchanged at 7.27.

On a `git archive` of the merge, with a copy of the pristine target:
- `cargo test -q -p nucleus-store` passes, Acceptance line 1: 40 test binaries, 401 passed, 0 failed.
- Acceptance lines 2–6 pass: `tree_model_exact`; `row_i_root_stable`; the five `btree_spec` tests; `btree_split`'s 9; and `btree_read`, `btree_create` and `btree_check` with 17, 11 and 12.
- The wasm32 build passes, Acceptance line 7.
- `cargo clippy -p nucleus-store --all-targets -- -D warnings` exits 0.
- `cargo fmt --all -- --check` exits 0.

No rebase is needed for a merge. A rework may start from the current scaffold.

## Runtimes (Limit 5) and the counts (RESULT item 4)

Each test was run alone on the pristine tip, at host load 8–15:
- `split_orders_exhaustive`: 50.7 s, which the limit only reports;
- `tree_model_exact`: 9.3 s;
- `split_boundaries_every_page_size`: 5.5 s;
- `t_height_bound_lowered`: 3.4 s, reported only;
- `tree_size_checks_every_page_size`: 1.2 s;
- every other new test: under 0.3 s.

Every test the limit binds is within 30 s.

The worker gave only lower bounds for the counts, so I measured them with a scratch replica of each test's loop:
- `t_height_bound`'s failing insert is the **474th**, which matches the card's Notes.
- `t_height_bound_lowered` reaches four levels at insert **474**.
- `row_i_root_stable` makes its third root split at insert **159**.
- `split_without_retained_ancestor_refused` makes **6** coupled inserts.

## REWORK items

**R1: the restart releases the gate after its last latch.**
- *Fix.* In `Op::restart` (`op.rs:357-364`), release the latched path, `self.path.clear()`, before `GateReleased` fires and before `self.gate = None`. `GateReleased` then fires holding the gate and no latch, as its doc says, and the gate goes after the last latch (§5.6 "Acquisition").
- *Pinning test*, in `tests/btree_spec.rs` or `tests/btree_split.rs`, as Probe A does it: at every `GateReleased`, a tree hook pins a page of the latched path (the root) holding nothing and `probe`s it. The probe must answer `true` at a restart and at the end.
- *Kill.* The tip's order, gate before path, must fail the test.

**R2: W4's safety test runs on a guard the context holds.**
- *Fix.* Push the child's `Held` onto `op.path` before `page::is_safe` (`write.rs:246-251`), then release the ancestors above it if it is safe. Do the same for L8 (1)'s `init_body(&mut made, ..)?`: push `made` onto `op.new_pages` first. No error may then find a guard outside the context (op.rs's own invariant, §9.2 item 1).
- *Pinning test*, as Probe B does it: a root over two leaves, one of which has a B+tree header that `page::header` refuses (bytes 26..28 set through `rewrite`), and an insert routing to that leaf. A pool hook records `poison().class()` at the leaf's first `Unpinned` after its `Pinned`. It must be `Some(DataCorrupted)`.
- *Kill.* The tip's local-guard order must fail the test.

**R3: `split_boundaries_every_page_size` at the three positions.**
- Families (A)–(D) must run with the new cell at the first, middle and last position of its leaf, as Work 6 says.
- Each case must keep the byte-exact free spaces, computing the separator cost from the test's own oracle for the cell's position.
- The test's doc must state it.

**Also, in the same rework (not REWORK causes by themselves).**
- Correct the NITs below.
- Report RESULT item 4's counts.
- State the forms used for rows 2 and 23. The card's forms run here: row 2's is caught only by `row_i_root_stable` (A-4a-C-F3), and row 23's by `insert_existing_key`.

## NITs

- NIT: `plan.rs:119` writes the window as `[⌈T/3⌉, ⌊2T/3⌉]`. The second bracket is wrong: the code and the module doc say `⌊2T/3⌋`.
- NIT: `btree_split.rs` `split_prefers_group_boundary`, the "inside" case comment: "The boundary at 3 is in the window; the byte-balanced point is 2". It is the reverse: the boundary is at 2 and the byte-balanced point at 3, as the fixture's first comment says. The assertions are right.
- NIT: `btree_spec.rs` base fixture: "LPIDs 1–4 under MapLeaf 0, 5 under MapLeaf 1". At fanout 4, MapLeaf 0 holds LPIDs 0–3. The layout still meets the card: `next_lpid` 6 lies under a MapLeaf that exists and maps no page the insert changes.
- NIT: `op.rs:36` and `op.rs:60` cite tests that do not exist: "`reader_keeps_its_cold_pin`'s writer twin" and "`reader_restarts_on_cold_child`'s writer twin". Only the reader's tests exist. `op.rs:59` also cites `t_alloc_restart_progress_no_free` for the cold page, but that test's path is resident. These paths are untested (A-4a-C-F2).
- NIT: `Ctl`'s restart budget (`btree_spec.rs`, `Shared::fire`) is a second budget `assert!`, beside `Steer`'s. Limit 3 says "`Steer`'s budget is the one `panic!`". It serves the same purpose.
- NIT: RESULT item 4's counts were not reported; this verdict gives them. RESULT's rows 2 and 23 used forms other than the card's (row 2 edited `separator_change`, which also serves the root; row 23 answered `Identical`), without saying they differ from the card's text.
- NIT (judgment, accepted): `ColdMapLeaf`'s `Unmapped` is `Internal`, not `Corrupt`. A MapLeaf is not "an LPID the path referenced", and either class poisons the store.
- NIT (judgment, accepted): `Progress<T>`, `Cause` with `From<Option<&AllocRestart>>`, and the `Restart` and `GateReleased` events reporting `mutated` as it is. Each keeps `alloc.rs` unchanged, and the last makes row 4 observable.

## Follow-ups

**A-4a-C-F1** (a spec reading, for P or the owner; pre-existing, from A-3c). S-STORE §5.6 bounds an allocation to "at most one restart in all" when no allocation runs concurrently and nothing changes its path. A-3c's allocator does not meet that bound for an allocation whose LPIDs straddle from `next_lpid`'s MapLeaf into a following empty MapLeaf, one that a restart creates or that S3 made:
- `buf/lpids.rs` `plan()` L1 counts the LPIDs from `next_lpid` on as free only under the held MapLeaf that covers `next_lpid`, which is the reading `cards/A-3c.local.md:155` pinned;
- the spec's sentence is "under a pinned new MapLeaf, the LPIDs from `next_lpid` on count as free";
- `t_split_reserve_order`'s parent-split variant restarts twice (`NeedMapLeaf(4)`, then `EmptiedMapLeaf(4)`). It asserts both restarts, and `next_lpid` advancing by 3, so it takes LPIDs 15–17. The worker's RESULT says `split_boundaries_every_page_size` (C) and (D) also depend on this reading, where their allocations straddle a MapLeaf.

The ruling picks one of two outcomes:
- the spec's reading stands: A-3c's L1 counts `next_lpid` on as free under every held MapLeaf at or past `next_lpid`'s; the retry then takes 16–18 after one restart; and A-4a-C's parent-split expectations change with it;
- or §5.6 restates the bound for this case.

The gate does not resolve it.

**A-4a-C-F2** (tests only, tier R; for A-4a-D or A-4a-E, which add tests to `btree`). The writer's restart and damage paths that no A-4a-C test drives. The sweep's survivors show each gap:
- (a) **W4's cold child.** G03, a blocking pin under the path's exclusive latches in place of the restart, survives. The test is a writer twin of `reader_restarts_on_cold_child`: a height-2 tree with the target leaf evicted, `Restart { cause: ColdPage(leaf) }` expected, and a pool hook at `LoadPublished` that `probe`s the root and must find it free. The same fixture judges the cold pin's lifetime, which G05, G48 and G53 show is unpinned.
- (b) **L6's NoFrame restart.** G04 (a waiting reserve under the latches), G27, G47 and G61 survive. The test is a split at a pool whose free frames are pinned, as `create_restarts_for_no_frame` does for `create`: `Restart { cause: NoFrame }`, the frames reserved holding nothing, and the kept frames counted.
- (c) **A retry's release of a kept dirty-MapLeaf pin that no planned page needs.** G02 survives. The test uses a hook at the restart that dirties a page the retry would have dirtied clean (a second insert from the hook's thread, holding nothing), then counts `pins_on` that MapLeaf before the next pin.
- (d) **The writer's damage branches.** Three survive: `Exists` at a creation (G29), an unmapped cold child (G30) and an inner cell naming LPID 0 in W4 (G31). Each must be `Corrupt`, poison the store, and mark before its first release, the last with R2's fix in place.
- (e) **A2's pin drop after `Taken`.** G28 survives. The test mirrors `create_keeps_the_mapleaf_pins_from_taken`.

op.rs's invariant list should then cite these tests in place of the "writer twins" it names today.

**A-4a-C-F3** (tests only; for A-4a-E or the next `btree` test card). I-TREE's model and Work 5.1's edges:
- (a) **`tree_model_exact` never reaches a leaf at depth 3.** The detector D1, `Internal` at any leaf of depth 3, is caught only by `row_i_root_stable`. No test anywhere has a non-root parent take a non-right-most child's split: detector D2 survives every binary. So the card's form of SEP-NOT-UPDATED (row 2: a non-root parent) survives `tree_model_exact` and is killed only on `row_i_root_stable`'s right-most path. The fix is a model case or a directed fixture of height ≥ 3 with random positions, under the card's pinned parameters or beside them.
- (b) **Work 5.1's pinned edges.**
  - The byte-balanced point's tie to the left (G12) and the boundary's tie to the left (G13).
  - The window's exact bounds `⌈T/3⌉` and `⌊2T/3⌋` (G14, G15, G18, G19).
  - The left half's room (G16; only the right half's room is tested).
  - The plan's cells "minus the marked ones" (G44, where the plan keeps the marked cells, survives). In every fixture the marked versions lie right of the split point, so `m` and `s1` come out the same either way. A fixture with marked cells left of the point closes it.
  - Each needs a directed leaf where the rule decides the point.
- (c) **Cascades the tests never make.**
  - No insert splits two non-root levels. `row_i_root_stable` stops at height 4, and each height-raising split passes through one non-root level. So G59 survives: the execution's page index is not advanced past the first splitting ancestor, so a second non-root split would overwrite that ancestor's new right page.
  - No two-level cascade has a parent's middle separator longer than the leaf's. So G60 survives: the plan carries the leaf's separator up instead of the parent's, and the next level's absorb-or-split decision on the copy could then disagree with the execution, which would end a valid insert in a drift `Internal`.
  - Both need a fixture of height ≥ 4 with a cascade through two non-root levels, and one where `up` is longer than `s1`.
- (d) **For A-4b, once its removals can leave a hole in an inner page:** a parent with a hole that absorbs only after `inner_rebuild`. G01 decides absorb-or-split by the contiguous free bytes, and is equivalent today because every inner page this card writes is rebuilt compact.

A-4a-F1 (a), (b), (d), A-4a-B-F2 and A-4a-B-F3 stay open under their own IDs (see above). This verdict adds no new ID for them.

## Mutants

Each mutant ran on its own fresh `git archive 64b2d8f3 nucleus/v3 nucleus/v2 | tar -x -m` extract, with a copy of the pristine target. Each ran whole binaries with `--no-fail-fast` under a 900 s timeout: the named binaries for the card rows, and all six btree binaries for the gate's own mutants unless noted. Every extract was deleted afterwards. The definitions are in `~/.cache/nv3-review/gate-A-4a-C/tools/mutants.py`.

**Card rows 1–28.** Every row is caught, and every named test fails, except row 2's `tree_model_exact`.

| row | mutant | form | failing test, line |
|---|---|---|---|
| 1 | SPLIT-OFF-BY-ONE | the plan's `s1` is `last(left)`, and the execution links the plan's `s1` | `tree_model_exact` (op 28: "check failed: … key above the subtree bound"), `split_orders_exhaustive` |
| 2 | SEP-NOT-UPDATED | card form: an absorbing **non-root** parent gets no change | `row_i_root_stable` (btree_model.rs:491, "three root splits in 20,000 inserts", left 2). **`tree_model_exact` passes** (A-4a-C-F3) |
| 3 | ROOT-MOVES | inner-root and leaf-root forms | `row_i_root_stable` (btree_model.rs:470, "the height after split 2"; leaf form "after split 1") |
| 4 | SPLIT-RESERVE-AFTER-PRUNE | L8 (2) before L5–L7, guard removed | `t_split_reserve_order` (btree_spec.rs:821, "Base: a restart followed a mutation: [(NeedMapLeaf(1), true)]"). With the guard left in: btree_spec.rs:775, the insert's XX000 stops S's flip ("Stopped(InternalError)") |
| 5 | ALLOC-READ-UNDER-P | `pin_page(MapLeaf, gated_latched)` under the latches | `t_split_reserve_order` base: a false probe, then the controller's poison (btree_spec.rs:775, "Stopped(DataCorrupted)") |
| 6 | SPLIT-RESERVE-ALWAYS | an allocation before L2–L3 for an unsafe leaf | `t_split_reserve_order_marks_fit` (btree_spec.rs:900, "the insert allocated or planned a split: [… Allocated { lpids: [2] } …]") |
| 7 | DIRTY-MAPLEAF-UNDER-P | L5's cold MapLeaf pinned with `gated_latched` | `t_split_reserve_order` dirty variant: a false probe (btree_spec.rs:775, "Dirty: … Stopped(DataCorrupted)") |
| 8 | ALLOC-RETRY-LOWEST | A-3c's L1 skipped | `t_alloc_restart_progress` (btree_spec.rs:1017, "the hook ran once") |
| 9 | ALLOC-NEW-MAPLEAF-IN-PLACE | A4's `pin_mapleaf` under the latches | `t_alloc_restart_progress_no_free` (btree_spec.rs:1154, "a probe found P or the leaf latched": `("create", MapLeaf(2), Ok(false), Ok(false))`). The whole binary then hangs in `t_split_reserve_order`: the mutant takes the gate a second time behind S's pending flip, which is inherent |
| 10 | DIRTY-MAPLEAF-PIN-DROPPED | the restart clears `dirty_pins` | `t_alloc_restart_progress_dirty` (btree_spec.rs:1324, "at most two restarts …: 4") |
| 11 | HEIGHT-SPLIT-UNCHECKED | | `t_height_bound` (btree_spec.rs:1414, "a tree reached H + 1 levels: [2, 3, 4]") |
| 12 | HEIGHT-DESCENT-UNCHECKED | W4's and R3's checks | `t_height_bound_lowered` (btree_spec.rs:1519, "a read of the tall tree: Some([0, 66])") |
| 13 | CREATE-WAIT-UNDER-MAPLEAF | MapLeaf pinned and latched exclusively around `wait_settled` | `split_waits_for_load_unlatched` (btree_split.rs:1624) |
| 14 | G4-TREE-KMAX-PLUS1 | | `tree_size_checks_every_page_size` (btree_split.rs:1288, "the key: New") |
| 15 | G-ERR-AS-ROOT | the plan's leaf branch | `split_without_retained_ancestor_refused` (btree_model.rs:410, "a split with no retained ancestor: New") |
| 16 | COUPLING-EARLY-RELEASE | | `tree_model_exact` (op 34: T-COUPLING `Internal`), `row_i_root_stable` |
| 17 | LEAF-SAFE-INNER-COST | | `tree_model_exact` (op 28: T-COUPLING `Internal`) |
| 18 | SEP-NOT-SHORTEST | consistent form: `s1 = first(right)`, linked | `split_separator_shortest` (btree_split.rs:1057, "one byte: the separator"), `split_orders_exhaustive` |
| 19 | SPLIT-IGNORES-GROUPS | | `split_prefers_group_boundary` (btree_split.rs:1197, "inside: the split point the build took"), `split_orders_exhaustive` |
| 20 | RESERVE-OVER | | `tree_model_exact` ("a leak: the allocated LPIDs are [1, 2, 3, 4] …"), `split_boundaries_every_page_size` ("(A) two LPIDs at 4096") |
| 21 | ROOT-RESERVE-ONE | `new_pages` counts one for a root split | `split_boundaries_every_page_size` ((A) at 4096: "the allocation gave fewer LPIDs than the plan needs"), `tree_model_exact` |
| 22 | PRUNE-NOT-APPLIED | L8 (2) skipped; also with the drift checks off | `split_boundaries_every_page_size` (btree_split.rs:725, "(B) the walk at 4096: no pruned version remains"), `t_split_reserve_order` ("Base: the walk") |
| 23 | DUP-OVERWRITES | card form: overwrite in place | `insert_existing_key` (btree_split.rs:1465, "a different value: New") |
| 24 | INSERT-ERR-NO-POISON | | `insert_existing_key` (btree_split.rs:1467, "the mark did not precede the first release") |
| 25 | POISON-AFTER-RELEASE | | `insert_existing_key` (btree_split.rs:1467) |
| 26 | VALIDATE-OFF | | `insert_validates_entries` (btree_split.rs:1391, "a key past its terminator: New") |
| 27 | MUTATE-OLD-EPOCH | | `mutation_takes_current_epoch` (btree_split.rs:1523) |
| 28 | DIRTY-MAPLEAF-UNPINNED | L5 skipped | `t_split_reserve_order` dirty variant: `mark_dirty`'s XX000 stops the flip (btree_spec.rs:775, "Dirty: … Stopped(InternalError)") |

**Work 11's re-run of A-0's four.** SPLIT-OFF-BY-ONE (row 1), G-ERR-AS-ROOT (row 15), COUPLING-EARLY-RELEASE (row 16) and LEAF-SAFE-INNER-COST (row 17) are all caught, as above.

**The follow-up probes.** They ran on all six binaries.
- SP10, SP11, SG30, SG31, SG68 and the reader's G03 are UNCAUGHT.
- OWN-3 is caught by 5 tests.
- O1-RESTARTPINNED-FIRST hangs `btree_create` at `restart_drops_emptied_mapleaf`, with `rc=124` after 900 s. Before the hang it fails `create_makes_empty_leaf_root` and `create_restarts_for_no_frame`.

See "The follow-ups this gate was asked to check" above.

**The gate's own mutants and the systematic sweep.** 62 edits, G01–G62: 26 caught, 1 caught only as a hang (G11), and 35 survivors. Of the survivors, 14 are findings for A-4a-C-F2 and 11 for A-4a-C-F3 (G01 among them, equivalent until A-4b); 8 are equivalent and 2 are NIT-level. Seven leaf-point edits (G12–G19, less G17) and G33 first ran on two binaries; each was re-run on all six. G33 is then caught, and the seven still survive.

The sweep covered every changed function of `write.rs`, `plan.rs` and `op.rs`'s new arms with these edits:
- comparisons flipped;
- `±1` on a depth, count, cost or index;
- checks and early returns made pass-throughs;
- the plan's booleans negated;
- every `restart` replaced by a blocking pin or wait under the latches;
- the card's two suggestions, which are G01 and G02.

*Caught:*
- G06 HEIGHT-SPLIT-GT: `t_height_bound`.
- G07 W4-DEPTH-GE: `t_height_bound`, `t_height_bound_lowered`.
- G34 PLANREADY-HEIGHT-OFF: `split_boundaries_every_page_size`, `t_height_bound`.
- G08 L3-MARKS-IGNORED, G10 FIT-PRUNE-SKIPPED and G43 ACCEPTS-NO-MARKS: `split_boundaries_every_page_size`, `t_split_reserve_order_marks_fit`.
- G17 WINDOW-ROOM-RIGHT-OFF: `split_prefers_group_boundary`.
- G20 SEPCHANGE-NO-OLD-BOUND: `tree_model_exact`.
- G21 SEPCHANGE-RIGHTMOST-KEEPS: 9 tests.
- G24 PLAN-LEAF-ROOT-BY-LEN and G52 W4-NEVER-RELEASE: `split_without_retained_ancestor_refused`.
- G25 L5-SKIP-ANCESTORS: 4 tests.
- G26 L5-DIRTY-ALSO: `t_split_reserve_order_marks_fit`.
- G32 L1-IDENTICAL-ALWAYS, the worker's form of row 23: `insert_existing_key`.
- G35 and G36, the size checks at `>=`: 5 tests each.
- G37 W1-NO-POISON: `insert_validates_entries`, `tree_size_checks_every_page_size`.
- G39 RESTART-NO-GATE-RELEASED-EVENT and G40 FINISH-MUTATED-FALSE: A-4a-B's `create_makes_empty_leaf_root` and `create_restarts_for_no_frame`.
- G41 COLDMAPLEAF-NOT-KEPT: `t_alloc_restart_progress_dirty`.
- G45 MARKS-FORWARD-ORDER: 5 tests.
- G49 ROOTSPLIT-AB-SWAP: 4 tests.
- G57 COPY-BODY-SKIPPED: 10 tests.
- G33 ROOT-SPLIT-HEIGHT-EVENT: `split_boundaries_every_page_size`.
- G58 LEAF-CHILD-WRONG-LPID: `row_i_root_stable`, `t_split_reserve_order` and `t_height_bound_lowered`. It then blocks in `t_height_bound` on the corrupted tree: 0 % CPU for more than 8 minutes.
- G62 ALLOC-ARM-KEEPS-EMPTIED: A-4a-B's `restart_drops_emptied_pin_before_pinning_another` and `restart_drops_emptied_mapleaf`.
- G11 RESTART-PATH-KEPT is caught only as a hang (`rc=124`). The kept latch self-deadlocks T1's retry, which is inherent.

*Survivors.* Each is a finding routed to a follow-up, or an equivalent with its reason:
- **Findings → A-4a-C-F2** (restart and damage paths no test drives):
  - G03 COLD-PAGE-PIN-UNDER-LATCH;
  - G04 NOFRAME-WAITS-UNDER-LATCH;
  - G02 KEEP-UNNEEDED-DIRTY-PIN: the plan's page set is the same on every single-threaded attempt;
  - G05 PASSED-NEVER, G48 PASSED-DEPTH-LT, G53 W4-PASSED-OFF and G42 COLDPAGE-NOT-KEPT: the cold pin's lifetime;
  - G27 L6-EXTRA-KEPT, G47 L6-RESTART-ON-NONE-ONLY and G61 NOFRAME-RESERVES-ONE: no NoFrame restart;
  - G28 A2-KEEPS-ALL-HELD;
  - G29 EXISTS-ACCEPTED, G30 COLD-UNMAPPED-NOT-DAMAGE and G31 W4-LPID0-ACCEPTED.
- **Findings → A-4a-C-F3** (I-TREE and Work 5.1 coverage):
  - G12, G13, G14, G15, G16, G18 and G19 (Work 5.1's ties, window bounds and left-half room);
  - G44 PLAN-MARKS-IGNORED;
  - G59 TAKEN-NOT-ADVANCED;
  - G60 CASCADE-PROPAGATES-LEAF-SEP;
  - G01 RAW-FREE-ABSORB: equivalent today, because every inner page this card writes is rebuilt compact; for A-4b.
- **Equivalent:**
  - G22 PLAN-ROOT-BY-INDEX and G23 EXEC-ROOT-BY-INDEX. A retained top page that is not the root was safe and absorbs, so the plan never splits a non-root page at path index 0. The hook's lone non-root leaf is the leaf branch's case, which G24 pins.
  - G46 LEVEL-UP-UNCHECKED: the plan computes `up` with the same function on the same list, so the check never fires on a correct plan.
  - G50 RESTART-COUNT-NOT-MUTATED-FLAG: the flag is false at every restart of a correct build; it exists to make row 4 observable.
  - G51 W3-ROOT-PIN-UNDER-GATE: at W3 the writer holds only the gate, and §5.6 says "Holding the gate shared across a page read is permitted".
  - G54 L7-MUTATED-NOT-SET: no restart is reachable after L7, and the second `FirstMutation` is unasserted.
  - G56 KIND-OF-SWAPPED: `init_body` rewrites the kind byte that `create` wrote.
  - G09 L2-SKIPPED: §10.3 lets the prune run "on any current-epoch leaf that a thread holds exclusively". The card's "FIT: no prune" is unpinned, which is only a NIT.
- **NIT-level:**
  - G38 W1-AFTER-GATE: the tests see the gate only as the tree event `GateAcquired`, which a direct `gate_shared` does not fire.
  - G55 L7-NO-FIRSTMUTATION-EVENT: `FirstMutation` never fires for a split. This is event placement only, like A-4a-B's O2.

*Detectors* (diagnostic edits, not mutants):
- D1 (`Internal` at any leaf of depth 3) is caught only by `row_i_root_stable`.
- D2 (`Internal` when a non-root parent takes a non-right-most child's split) survives all six binaries.
