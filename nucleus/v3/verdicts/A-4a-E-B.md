Card: A-4a-E-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 0cc1e13d-cfdb-4d6e-965d-224545d8069f (T3 Code review sub-agent, the independent P gate for A-4a-E-B, tier R, effort high by the owner's brief; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, its card gate, its split, nor the implementation, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: f5e4a15480e9b4e06f3b113e4c115ca9d5ec8071
Mutants: each on its own fresh `git archive f5e4a154 nucleus/v3 nucleus/v2 | tar -x -m` extract, a copied pristine target, only the named binary whole, no fail-fast, CARGO_BUILD_JOBS=4, two at a time, extract and target deleted after; harness kills by `harness::census` at the card's seed, depth 3, 1000 executions, max_steps 400 000 (one census each, per the owner's effort brief): 1 MAPLEAF-CREATE-UNCONDITIONAL -> t_alloc_restart_race_written (X.check(): Lpid(56) unmapped; X's get Corrupt) (+ _mapinner, _level; run (1) _resident PASSES, as the card expects: create answers Exists); 2 MAPLEAF-FRAME-UNDER-INNER -> t_alloc_restart_race_resident and t_alloc_restart_race_written (probe false at B's EvictWrite, confirmed by a diagnostic print: resident probes [false], written [false]) (+ _mapinner, _level); 3 MAPLEAF-EXISTS-BY-REF -> EQUIVALENT (run: all four btree_race tests pass; by reading pool.rs `create` (2198): it reads no ref, and its C4 table lookup answers Exists for a live frame and Loading for one being loaded, so every case where the mutant creates or pins reaches what a correct A4 reaches); 4 MAPLEAF-WAIT-UNDER-INNER -> t_alloc_restart_race_loading (census: Deadlock 1000 of 1000); 5 MAPINNER-CREATE-UNCONDITIONAL -> t_alloc_restart_race_mapinner (Lpid(44) unmapped) (+ _written, _level); 6 LEVEL-GROW-UNCONDITIONAL -> t_alloc_restart_race_level ("B's growth changed the map's inners: 37 after A, 43 after B"; Lpid(64) unmapped); 7 RESTART-KEEPS-EMPTY-MAPLEAF -> t_alloc_restart_pool_floor (the tracker: "a thread holds 6 MapLeaf pins ..., past 5"; 0.08 s, no hang); 8 MAPPIN-KEPT -> t_pool_floor_scattered_full (at the fixture's `stats().free == 89` assertion, btree_floor.rs:181, before any thread: NIT-3) (+ t_alloc_restart_pool_floor); 9 READER-IO-UNDER-LATCH -> t_root_latch_fair_cold (census: violation 1000 of 1000, the reader's rule at LoadPublished for Lpid(2)); 10 READER-WAIT-UNDER-LATCH -> t_root_latch_fair_cold_loading (census: Deadlock 1000 of 1000); 11 CREATE-WAIT-UNDER-MAPLEAF -> t_pin_load_race_l (census: Deadlock 1000 of 1000) | own: OWN1 ROUND-ONE-FEWER + RESTART-KEEPS-EMPTY-MAPLEAF (the card's suggestion: each hooked round takes one LPID fewer than its MapLeafs hold, here none) -> t_alloc_restart_pool_floor, CAUGHT by the tracker (6 MapLeaf pins), where the card predicted UNCAUGHT; control OWN1b (the round edit alone, correct engine) -> passes; so the kill does not rest on the rounds alone: the other insert's allocations empty MapLeafs too (§5.6's "LPIDs another operation took"), a second, legitimate path; OWN2 MAPLEAF-LOAD-UNDER-INNER (A4 loads `M` with `pin_page` holding the MapInner's latch) -> t_alloc_restart_race_written (probes [true, false]: the probe at B's LoadPublished) (+ _mapinner, _level; _resident passes, no load there)
Followups: A-4a-E-B-F1, A-4a-E-B-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `f5e4a15480e9b4e06f3b113e4c115ca9d5ec8071` (base `67bf1338`; scaffold at the gate run `1c68e4b0`, which adds A-3c-C-E, C-2f and C-2-SPEC-4).

- **Gate run:** `GATE EXIT=0`. Stderr is empty (0 bytes), all 110 `test result:` lines are ok, and every step is `EXIT=0`. enforcement-tests was skipped, since nothing under `scripts/` or `tools/` changed. The harness binary ran in 48 s.
- **Trial merge onto `1c68e4b0`** is clean (`merge --no-ff`, no conflict). A-3c-C-E's `wb_support` edits (`ckpt::fixture_oracle`, `geom`, `check_image`; `WbFile::fail_read_at`/`short_read_at`) are additive. On the merged tree, `--test btree_race --test btree_floor --test btree_harness` pass: 4, 2 and 4 passed, the harness binary in 83 s under the gate run's load.
- **Scope:** five files, all in Touch only. `src/` changes one doc sentence, Work 1's, which names the three new files. `btree_support/` is unchanged, the only `allow` is Limit 7's, there is no `unsafe`, and there is no `unwrap`/`expect` outside a `#[test]` fn.
- **Mutants:** 10 of the 11 rows are killed at the named test. Row 3 is EQUIVALENT, by run and by reading. The four harness kills each fail 1000 of 1000 executions in census. My own OWN2 is killed. The card's suggested sensitivity mutant (OWN1) is also killed, through a second legitimate path.
- **Worker's ESCALATE 1 is confirmed:** an engine livelock (F2). It is pre-existing engine code (`buf/lpids.rs` L1 with A4's one-MapLeaf restart), not this card's code. This card's fixtures keep off it without weakening any form the card names.
- **Worker's ESCALATE 2 is confirmed:** a card defect. The card's `H_min` 3 for the pool-floor variant contradicts L4. The worker's `H_min` 4 / `F_min(4, 4)` keeps the spec's text, "a pool of exactly the minimum".
- **One test defect, non-blocking (F1):** the cold variants' "no `EvictWrite` after `GateExclusiveWaiting`" check is vacuous.
- **A-4a-C-F1 stays open, but changed:** it is no longer only a restart-bound question. Its L1 reading produces a reproduced livelock, F2. A-4a-E-D1 (run (3)'s S2 read-back under the harness) stays deferred, unchanged. F1 can go with it to the first card that edits `tests/btree_harness.rs`.

## 1. The gate run

- **The extract:** the scaffold's `fresh-gate.sh` and `git-env.sh`, from a shallow `--no-local` clone of `nucleus/v3-scaffold` with replace objects and grafts off. The scaffold id was `1c68e4b0f0b420578512008ccc1a971c38da9463`. No file failed to extract, and `$fg` was removed afterwards.
- **The command:** run under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4a-E-B`, on the full tip id. It started before any other work of this gate.
- **The output:**

```
fresh-gate: commit f5e4a15480e9b4e06f3b113e4c115ca9d5ec8071
fresh-gate: base 1c68e4b0f0b420578512008ccc1a971c38da9463
fresh-gate: checks passed (5166 files hashed in 1.54 s)
fresh-gate: 2 file(s) matched through their eol conversion
…
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
STEP api-surface-selftest EXIT=0
STEP api-surface EXIT=0
GATE EXIT=0
```

- **Host smoke:** the card has no `## Host smoke` section, so there is nothing to run.
- **The Interim Acceptance rule:** no Acceptance line takes `cargo test`'s stdout. Lines 1–4 are plain `cargo test` runs, and 6–8 are greps over files and diffs. No line is weak.

## 2. Review against the card

- **Work 0 and Work 1.** The bindings are used as the card lists them. One exception: `wb_pool` cannot open `F_min(3, 3)` at `H_min` 3, so the race variants and the pool-floor variant use `store_at_floor` on `WbFile` (`with_writeback_at_floor_for_tests`). Each asserts `sizing().minimum` and `height_bound()` itself, which is correct. Work 1's sentence is the A-4a-D-F1 site, completed.
- **Work 2: `btree_race.rs`.**
  - **The fixture asserts before any thread:**
    - `F_min(3, 3)` is 70 and equals `minimum`, at `H` 3.
    - `next_lpid` is `a`, at a MapLeaf boundary. `M` has no frame and a null ref.
    - Both paths are dirty and pinned by the controller.
    - The I-MAP-GROW geometry: for the MapInner race, a root of level ≥ 2 and `M`'s level-1 MapInner absent; for the level race, `M` equal to the root's cover.
    - Run (1)'s and run (2)'s states.
    - The fill is spares alone, with 0 reserved asserted and no unpinned clean frame.
  - **The script** pauses B as the card places it: at its `Restart` for runs (1) and (2); at its `(r − 1)`-th `GrowLocking` for the MapInner race (the 4th, for root level 5); at its first `GrowLocking` for the level race. While B holds no latch, the controller's waiting calls are allowed (Limit 3). At B's `Restart` the gate is checked grantable.
  - **The probe** at each of B's `EvictWrite` and `LoadPublished` in its window: a probe thread on `latch_leaf_parent` against its `MapLatchWaiting` report, with a `fail_stop` mark on `false`. The test records, releases all, joins B and the probes, then asserts.
  - **The image check:** everything is evicted in epoch 1, then `s1_flip`, `s1_checkpoint` (image 1), and the test's own walk of the image through `WbFile::peek`, `page::verify` and `check_map_page` (`s2_tree_pages`). The mapped set must equal both trees' `pages()` plus the spares, hold `a` and `a + 1`, and each page's cells must equal the pool's, read before the flip.
  - Every pass condition of the card is asserted.
- **The worker's later fixture changes.** Each keeps the card's intent:
  - **The spares-only fill (69c6ac25, 20818b82)** is the card's literal form, "a pin and an insert that fits, each", with 0 reserved asserted. The I-MAP-GROW variants moved to `a` 44 and 64 so that the spares suffice. The card fixes no `a`, and the geometry is asserted.
  - **Run (3) at `a` 8 with one spare.** The rest of the free frames are taken by the controller's own reservations, held to the joins. This departs from the card's mechanism, not from its state: `free` 0 and no unpinned clean frame are asserted, so B's frame acquisition must still evict a dirty page. The pool, executions and step budget are unchanged. Accepted (NIT-4).
  - **The pool-floor round end (f5e4a154).** When Z ends inside a round, the controller stops serving rounds and records it, so the mutant now fails in 0.08 s instead of hanging. This is correct.
- **Work 3: `t_alloc_restart_pool_floor`.**
  - **The fixture:** `X` and `Y` of height 3, with full target, parent and root pages (`NO_ROOM`). There are 22 spares, each the lowest free LPID under an evicted MapLeaf of its own, with no path page's MapLeaf among them (asserted) and the free set exactly the spares (asserted). Everything is evicted, then one S1 flip, and nothing is mutated until the variant's flip.
  - **The rounds:** at both inserts' first `RestartPinned`, the flip's `GateExclusiveWaiting` is seen (the controller holds the gate shared so that it can fire), then both `GateSharedBlocking`s, then the flip ends. After that, up to `h + 2` hooked rounds per insert run at `BeforeAlloc`, in which Z takes every free LPID under the held MapLeafs, one split at a time. `R_MAP` is checked at each round's end.
  - **The tracker** counts per-thread pins at limits `h + 2` = 5 MapLeafs and 10 tree pages, and marks the store on a violation.
  - **The restart accounting** is strict: every restart must be charged, a `NoFrame` restart is uncharged and so fails, and the bound is checked. Then `check()` of all three trees and `leak_check`.
  - **`H_min` 4:** see F2's note and NIT-1.
- **Work 3: `t_pool_floor_scattered_full`.** This is A-3c's form with its numbers and `take_terms`, but with 123 `BTree::create`s (`next_lpid` 124 and root level 6, asserted) and inserts into the trees rooted at `2i + 1`. A-3c's layout assertions are unchanged.
- **Works 4–6.**
  - `Ctl` serves as `ModelSteer` and `ModelPauser` on the facade over `P`, so under `Shuttle` every pause is a model-checked wait. No harness body panics: each returns `Err`, and only the `#[test]` fn unwraps `check`'s result.
  - Each harness test states its seed, its 1000 executions and its 400 000 steps, and asserts `executions == 1000`.
  - **Case (l)** asserts T1's `Unmapped`, T3's `New`, and one frame holding `K` with T3's page.
  - **The cold variants** pause Rd at its first `TableLocking` after the root's `LatchTaking`, where it holds the root shared. Then W's `LatchQueued`, then S1's `GateExclusiveWaiting`, then Rd is released. In run 2, Ld is released at Rd's `LoadWaiting`. The reader's rule marks Rd from the root's `LatchTaking` to its `ReaderRestart`.
  - **The exception** is F1.

## 3. Findings

- **F1, a test defect, non-blocking (`btree_harness.rs`, `latch_fair_cold`, the check after the joins).**
  - The pass condition "no `EvictWrite` after `GateExclusiveWaiting`" is written as `log[s1_at..].iter().any(|msg| msg.is_pool_at(EvictWrite, PageKey::Lpid(0)))`.
  - `EvictWrite` fires with the victim's key (`evict.rs:330`, `self.fire(HookPoint::EvictWrite, key, f)`), and `Lpid(0)` is `NO_KEY` (`wb.rs:75`), which is never a victim. So the check can never match, and that pass condition is unchecked.
  - It does not block the merge: the pool has frames to spare (`F_min(4, 5)` for a three-page tree), and a dirty eviction of a page dirty at the flip would meet the touch check's refusal and fail the test anyway.
  - The fix is to match any `Msg::Pool { point: EvictWrite, .. }`, as the unused `"evict write"` report already does.
- **F2, an engine liveness defect, confirmed with a minimal reproduction (pre-existing; outside this card).**
  - This is the worker's ESCALATE 1, reproduced on the unmutated tip `f5e4a154`. The reproduction is a single-threaded test, scratch only and not committed, kept at `~/.cache/nv3-review/gate-A-4a-E-B/tools/zz_esc1.rs`.
  - **Setup:** `btree_support::store(4096, 34, FANOUT = 4, 1)`. Make a leaf root at LPID 1 and fill it with four maximum cells. Make nine spare trees (LPIDs 2..10), so `next_lpid` is 11, the last LPID under MapLeaf 2, with no free LPID. Then `evict_all` and reload the root.
  - **Action:** insert the fifth maximum cell. It plans a leaf-root split of 2 LPIDs, 11 and 12, which straddle MapLeafs 2 and 3.
  - **Result:** the insert never ends. Its restart causes are `NeedMapLeaf(2)`, `NeedMapLeaf(3)`, then `EmptiedMapLeaf(3)` repeated; a hook stopped it at 40 restarts, with no `Allocated`. L1 (`buf/lpids.rs` `plan()`) counts the fresh LPIDs from `next_lpid` on as free only under the MapLeaf that covers `next_lpid`. So MapLeaf 3 is "emptied", its pin dropped and re-taken, for ever.
  - It breaks §5.6's "with no concurrent allocation and no change to its path, an allocation restarts at most once in all". It is a liveness break, not a bound overrun, and any multi-LPID split whose fresh LPIDs straddle a MapLeaf boundary, with no free LPID below, hits it.
  - This is A-4a-C-F1's reading taken to its end. It needs that spec ruling and an engine card (L1 counting fresh LPIDs under every held MapLeaf, or A4 pinning every MapLeaf the allocation needs), with this reproduction as its regression test.
  - Not this card's defect. Its forms keep every insert off fresh LPIDs (22 spares) without weakening any fixture the card names. The worker reported it but left it unreproduced.
- **NIT-1 (ESCALATE 2, a card defect, confirmed by reading).**
  - The card's pool-floor fixture, `h` = 3 at `H_min` = 3, cannot hold: a height-3 cascade to the root makes 4 levels, and L4 (`write.rs:343`, `plan.root_split && plan.height >= h_max`) refuses it with 53200.
  - S-STORE's row says only "a pool of exactly the minimum", which `F_min(4, 4)` = 108 at `H` 4 is.
  - The tracker keeps the card's `h + 2` = 5 MapLeaf pins, stricter than §5.4's `H + 2` at the `H` the test runs. The correct build peaks at 4, and the mutant reaches 6.
  - The next card or plan text that restates the variant should say `H_min = h + 1`.
- **NIT-2:** in `btree_race.rs` `race()`, `image_check(...).map_err(said)?` returns early when a probe's mark has stopped the store. The kill then reads only `Stopped(InternalError)`, and the probe record the card says the test "fails on" is lost. The kill is still the probe's: my diagnostic run shows `false` probes. The record should be reported before the image check, or the image check's error appended to `problems`.
- **NIT-3:** MAPPIN-KEPT kills `t_pool_floor_scattered_full` at the fixture's layout assertion, not by `UnpinWait`, as the worker reported.
- **NIT-4:** run (3)'s fill uses one spare plus controller reservations; see §2.
- **NIT-5:** the level race does not assert `level_at_pause == shape_before.root_level` explicitly. It is implied by the fixture's cover assertion and by "A added one level".
- **NIT-6:** the card asks for harness kills to be censused on two runs. I ran one census each, at the card's seed with PCT (deterministic), per the owner's effort brief. Each was 1000 of 1000, and the worker reports the same on two runs.
- **OWN1:** the card predicted the round-count mutant would leave RESTART-KEEPS-EMPTY-MAPLEAF uncaught. It does not, because concurrent allocations also empty MapLeafs. The rounds are therefore not the only route to the kill. That is not a defect, since both routes are §5.6's causes. It is recorded so that no later card reads the kill as the rounds' alone.

## 4. Follow-ups

- **A-4a-E-B-F1 (test; with A-4a-E-D1, to the first card after A-3c-C-E that edits `tests/btree_harness.rs`, proposed A-4c).**
  - Make `t_root_latch_fair_cold(_loading)`'s "no `EvictWrite` after `GateExclusiveWaiting`" check match every `EvictWrite`, whatever its key; today it filters on `NO_KEY` and can never fire.
  - Its kill is a mutant or a fixture change that evicts a dirty page after S1's request, which must then fail.
  - It may fold in NIT-2's `btree_race.rs` change if that card's Touch list allows.
- **A-4a-E-B-F2 (engine liveness defect, escalated to P / the owner, tied to A-4a-C-F1).**
  - An allocation whose fresh LPIDs straddle a MapLeaf boundary, with no free LPID below `next_lpid`, restarts for ever on this code. The cause is L1's "fresh LPIDs free only under the MapLeaf covering `next_lpid`", together with A4 pinning one MapLeaf per restart. The minimal reproduction is in §3 F2.
  - A spec ruling on A-4a-C-F1 decides the remedy: widen L1, or let one restart pin every MapLeaf the allocation needs. An engine card then lands it with the reproduction as a regression test.
  - The ruling and engine card may also change the restart counts that `t_split_reserve_order`'s parent-split variant and `t_alloc_restart_pool_floor`'s accounting assert, but not their kills.
  - It should be ranked ahead of features that grow stores past a MapLeaf boundary under splits.
