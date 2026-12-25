Card: A-5-B
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent (Claude Opus 5.6, claude-opus-5-6), session 0247ed14-46b5-47bb-a483-43428b314ff9, launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor the code
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: b9fdc44033f490c75832fcccbf20b44c413b0f07
Mutants: card: CHAIN-BUILD-UNDER-P -> t_chain_build_shape + chain_split_keeps_the_left_leaf, BUILD-OLD-EPOCH -> chain_build_after_flip_images + chain_image_after_map_growth, PATCH-SKIPPED -> chain_round_trip and nine more, PATCH-LEFT-LEAF -> t_chain_build_shape + chain_split_keeps_the_left_leaf, INLINE-BOUND -> chain_round_trip, OWN-GATE -> btree_chain_write (hang) + chain_build_against_flip, MAPLEAF-CREATE-UNCONDITIONAL -> chain_build_after_splits + t_chain_build_shape, CURRENT-MAP-DROPPED -> chain_waits_for_a_frame, PINS-KEPT -> t_chain_build_shape + chain_split_keeps_the_left_leaf, REINSERT-ADMITTED -> chain_reinsert_is_refused, DELETE-STRANDS-CHAIN -> chain_bearing_removals_are_refused, SWEEP-FREES-NO-CHAIN -> sweep_refuses_a_chain_mark, G1-PREVIOUS-PIN-KEPT -> chain_walks_hold_one_page + chain_damage_reads (and a hang), G2-CHECK-WALKS-UNDER-LEAF -> chain_walks_hold_one_page, G5-PAST-END-EMPTY -> overflow_page_refusals, G7-READ-NO-BROADCAST -> chain_read_and_check; of F1 to F3: MAPLEAF-OLD-EPOCH -> chain_image_after_map_growth, GATE-RESTART-OLD-EPOCH -> created_pages_image_after_map_growth, G14-FIRST-UNMAPPABLE -> chain_damage_reads, GATE-SIBLING-KEPT -> chain_split_keeps_the_left_leaf, GATE-HOLD-NOTHING -> t_chain_build_shape (hang), GATE-EXISTS-RES-LOCAL -> chain_reinsert_is_refused, GATE-FRAMES-KEPT -> chain_waits_for_a_frame; this gate's: R2-PATCH-SHIFT -> chain_round_trip and others, R2-COMPARE-VALUE -> UNCAUGHT (equivalent on an undamaged page, section 5)
Followups: none

## Verdict in brief

**MERGE.** This is the short second gate. It follows verdict bdc6ed8420eef65d987bad3ca16545622db85534 on 16618d56c62fc19fdd67b415f6073de28e5c1307 (`keep/A-5-B-r1`) and carries over what that settled: where each guard is, the two departures from the prototype, deadlock and starvation, what a crash or a failed build leaves. The replay changed three places, each because SCALE-1 or the A-4c chain asks for it. The seventh commit closes A-5-B-F1, F2 and F3. The tip compiles and passes merged with the scaffold, and with A-7b-E on top of it. No defect found.

## Gate run

The scaffold's own `fresh-gate.sh` and `git-env.sh`, from f86dfc0ddad05f0aadc8e3c142731773ee3b1314. `fresh-gate: commit b9fdc44033f490c75832fcccbf20b44c413b0f07`, `fresh-gate: base f86dfc0ddad05f0aadc8e3c142731773ee3b1314`, `fresh-gate: checks passed (5301 files hashed in 5.80 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`. `run-tests: 125 of 125 ok in 1663 s`; every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. 1555 tests passed, 0 failed, 1 ignored. Stderr held one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`.

The other runs below were on a test machine unless they say otherwise, each ended by its line `vm-rc=0`. The mutant run's first attempt was lost to a fault of the machine and was run again whole.

## 1. Old against new

My `git range-diff 9169ad1f..16618d56 02482536..b9fdc440` is byte for byte the implementer's: commits 2, 4 and 5 equal, 1, 3 and 6 differ, 7 is new.

- **Commit 1, `leaf_patch_tail`.** Reads through one `Body`, whose block ends with one integer; the page is written after it. The offset is the old one, `off + len`.
- **Commit 3, L1 of `leaf_step`.** Only context lines differ, plus the cell's reader. The compare is `held == args.given && args.data.is_none()`. `chain::of(held)` answers copied numbers, and every way out of the block that borrows the leaf either returns or ends it. `release_above_child` runs later, in `settle_chain`, with nothing borrowed from the leaf.
- **Commit 6, `lib.rs`.** Doc lines: the latch-scope tracker's departure is gone, as A-4c-B has it.

## 2. What SCALE-1 and the A-4c chain mean for the build

- **The mark on every wait.** The build waits for a frame, a load, a map latch and a MapLeaf's latch. Each has the mark in its predicate and is reached by `Pool::broadcast`; the build adds no wait of its own. Run on both merged trees, by two tests of mine: a reader asleep on the leaf's latch while the build fails answers `Stopped`; a build asleep for a frame, holding its leaf, while another thread fails the store and no frame ever comes back, ends with `Stopped` and lets the leaf go. I ran no mutant of the pool's waits against them: A-4c's own tests hold those.
- **The stop's broadcast.** It takes each latch's internal mutex and no latch. `fail_stop` drops the `Op`, the leaf with it, before it broadcasts, and the in-place step's own `fail_stop` runs while the operation still holds the leaf, which the broadcast does not need.
- **The tracker.** The build holds a tree leaf and asks for map latches and MapLeafs, which the order allows, and it requests no MapInner under a MapLeaf. A chain page has no rank, so the tracker passes it; that hole is already A-4c-B-F1's. 160 inserts, a chain in every fourth, evictions and a flip: no report, on both merged trees.
- **SCALE-1's counts** are of reads. The build adds none to a descent: `settle_chain` returns at once for an inline value, and parses again only after it has changed the page. `page_body` passes.
- **S-STORE 7.33** changes no sentence of what the build does. A build supersedes no home, so homes in doubt do not touch it.

## 3. The follow-ups

Each mutant fails for the reason its row was written for.

| | Mutant | What the test says |
|---|---|---|
| F1 | MAPLEAF-OLD-EPOCH | `MapLeaf 19's epoch-2 content has content epoch 1 and no record names an entry of it` at image 2 |
| F1 | GATE-RESTART-OLD-EPOCH | the same of MapLeaf 18, where creations grow the map |
| F2 | G14-FIRST-UNMAPPABLE | the new row: `read_chain` answers `Invalid`, not XX001 |
| F3 (a) | GATE-SIBLING-KEPT | `the leaf lost the cell the insert placed`, first half of the test |
| F3 (b) | GATE-HOLD-NOTHING | `t_chain_build_shape` alone never ends; the other eleven pass |
| F3 (c) | GATE-EXISTS-RES-LOCAL | the reserved frames are back to 3 before the first release, where 4 were due |
| F3 (c) | GATE-FRAMES-KEPT | 5 reserved at `LeafOnly`, where 3 were due |

**F1, F2 and F3 are closed**, (c) of F3 through a seam that exists, `Pool::stats().reserved`. With F2 the open part of A-5-F3 (G14) closes too.

`fill` is the old loop of `shape`, moved: the same read of the free bytes, the same keys, costs and order. So the older rows of `t_chain_build_shape` have the shape they had. `n >= 32` in place of `n == 32` changes only the new row's answer.

The twelve tests of `btree_chain_write` took 1.4 s in the fresh gate on the loaded host.

## 4. The merged trees

Both merges are clean in text. On each: `cargo test --no-run -p nucleus-store --all-targets --features test-hooks`, the plain library build, clippy of all targets with `test-hooks` and of the library alone with `-D warnings`, and fmt, all 0. The only compiler warning was in a test of mine.

- **With the scaffold f86dfc0d** (tree 2108a3668e47b9f219f644fb8a07d8c2433c0e51): 15 binaries, 118 passed, 0 failed, among them the three chain files, `btree_split`, `btree_restart`, `btree_edges`, `latch_scope`, `latch_mark`, `free_set`, `page_body` and `ck_step2`. `home_race` does not exist there.
- **With card/v3-A-7b-E 5bd609bc478c0ab903195a0333814ac2a4dbbcc5 on top** (tree 7d0d9aa08fa77a153c4153c10982cd4b403431d5): the whole crate, 64 binaries, 656 passed, 0 failed, `home_race` (6), `free_set` (12) and `latch_scope` (8) among them; `cargo check --workspace --all-targets` passes. No file is changed by both cards. In meaning they meet at the MapLeafs: A-7b-E sets the current homes of image `k`'s records, and a build's pages, born after the flip, are in no such record. The two new image tests run a second checkpoint over exactly that.

The counts include three files of this gate (8 tests), the first gate's sweep of faults at every write, read and eviction of a cold build among them.

Whichever of the two cards merges second still needs its merge compiled if either tip moves.

## 5. Mutants

All 16 of the card's, the 7 of the follow-ups and the implementer's 9 others are caught. One build of the tip behind a run-time switch, the implementer's `schema.py`, which I read; with no switch set every file passes. The harness ran with OWN-GATE and BUILD-OLD-EPOCH and fails with both.

Mine, on the lines the replay touched:

- R2-PATCH-SHIFT, the patch one byte early: caught by ten tests.
- R2-COMPARE-VALUE, SCALE-1's `held == args.value` beside this card's compare: uncaught, and equivalent on an undamaged page. For an inline value the two are the same bytes. For a chain `args.value` ends with a first LPID of 0, which no stored cell has. A-5-E replaces the compare.

## 6. Scope and Acceptance

Sixteen files, all in Touch only. On a fresh clone at the tip: line 1 binary by binary, 60 binaries, 639 passed, 0 failed, and 2 doc tests; 2 (`12 passed`), 3 (`5 passed`), 4 (`2 passed`), 5 (`named tests: 15 listed`), 6 (`size row: moved`), 7 (`wasm32 build: ok`), 8 (`timing words: none; docs: narrowed`), 9 (`scope: ok`, here, since it needs git); 10 is the fresh gate. The NIT of the first verdict is fixed.

## Not run

`fresh-gate.sh` on the merged trees; the promotion's gate does that. Tests of crates other than `nucleus-store` on them. The harness against the mutants not named in section 5. The six replayed commits one by one. The 16 mutants on separate extracts, or on a merged tree.

Evidence: `~/.cache/nv3-review/gate-A-5-B-r2/` (`logs/fresh.*`, `r/vm.*.out`, `schema.py`, `gate_stop.rs`, `gate_scope.rs`, `gate_mine.rs`).
