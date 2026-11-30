Card: A-4a-E
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 92b85aea-7520-4ff9-a339-d7a62db8516f (T3 Code review sub-agent, the independent P gate for A-4a-E, tier R, effort max; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, its card gate, its split, nor the implementation, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 1a78d8adc4d5ddb82f252dd3985b0d22a38bd2a3
Mutants: each on its own fresh `git archive 1a78d8ad nucleus/v3 nucleus/v2 | tar -x -m` extract, a copied pristine target with nucleus-store's artifacts deleted, both new binaries (btree_restart, btree_edges) whole, no fail-fast, CARGO_BUILD_JOBS=4, three at a time, extract and target deleted after: 1 G04 NOFRAME-WAITS-UNDER-LATCH -> insert_restarts_for_no_frame; 2 G61 NOFRAME-RESERVES-ONE -> insert_restarts_for_no_frame; 3 G27 L6-EXTRA-KEPT -> insert_releases_frames_its_retry_does_not_need; 4 G47 L6-RESTART-ON-NONE-ONLY -> EQUIVALENT (run: survives both binaries; by reading, try_reserve_with never returns Err(Restart)); 5 G02 KEEP-UNNEEDED-DIRTY-PIN -> retry_releases_an_unneeded_dirty_mapleaf_pin; 6 G29 EXISTS-ACCEPTED -> split_creation_finds_a_live_page; 7 G28 A2-KEEPS-ALL-HELD -> alloc_drops_held_pins_it_took_nothing_under; 8 G12 LEAF-POINT-BALANCED-LE -> split_point_edges (BAL-TIE); 9 G13 GROUP-NEAREST-LE -> split_point_edges (GROUP-TIE) (+ split_cascades_two_nonroot_levels); 10 G14 WINDOW-LO-OPEN -> split_point_edges (WIN-LO); 11 G15 WINDOW-HI-OPEN -> split_point_edges (WIN-HI); 12 G16 WINDOW-ROOM-LEFT-OFF -> split_point_edges (LEFT-ROOM); 13 G18 THIRD-LO-FLOOR -> split_point_edges (THIRD-LO); 14 G19 THIRD-HI-CEIL -> split_point_edges (THIRD-HI); 15 G59 TAKEN-NOT-ADVANCED -> split_cascades_two_nonroot_levels; 16 G60 CASCADE-PROPAGATES-LEAF-SEP -> split_cascades_two_nonroot_levels; 17 G01 RAW-FREE-ABSORB -> split_absorbs_into_a_parent_with_a_hole | G44 PLAN-MARKS-IGNORED re-confirmed -> tree_model_prune (btree_prune) | own: OWN1 NOFRAME-RESERVE-BEFORE-RELEASE -> insert_restarts_for_no_frame; OWN2 NOFRAME-RESERVES-EXTRA -> insert_restarts_for_no_frame; OWN3 EXISTS-RELEASES-BEFORE-MARK -> split_creation_finds_a_live_page; OWN4 EXEC-PROPAGATES-CHILD-SEP -> split_cascades_two_nonroot_levels; OWN5 EXEC-ABSORB-RAW-FREE -> split_absorbs_into_a_parent_with_a_hole; OWN6 WINDOW-FIRST-NOT-NEAREST -> UNCAUGHT (both new binaries, then btree_split and btree_model, then the whole nucleus-store suite: 43 test-result lines, 467 passed; not one of Work 5.1's pinned edges, so not this card's defect; follow-up A-4a-E-F1)
Followups: A-4a-E-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `1a78d8adc4d5ddb82f252dd3985b0d22a38bd2a3` (base `6a8df3d1`; scaffold at the gate run `f8ae9660`, C-2e, nucleus-sql only).

- **The gate run passes:** `GATE EXIT=0`. Its stderr is empty. 107 `test result:` lines are all ok. Every step is `EXIT=0`, and enforcement-tests is skipped, since nothing under `scripts/` or `tools/` changed.
- **The split card is faithful.** The amended draft is the draft with AM-1…AM-25 applied, byte for byte. The card's Works 1–3 and rows 1–17 are the amended Works 1–3 and rows 12–28, changed only as GATE.md §6 directs.
- **Work 1 closes A-4a-D-F1.** Each of the five sites carries the card's new text, and every changed `src/` and `Cargo.toml` line is a comment.
- **Works 2 and 3 meet the card.** Each fixture asserts the state its spec sentence names before the operation runs. Each test asserts the card's pass conditions. The one threaded test records, releases, joins, then asserts.
- **Mutants.** 16 of the 17 rows are killed at the named test, on fresh extracts. Row 4 (G47) survives and is EQUIVALENT by reading. G44 is still killed by `tree_model_prune`. Five of my six own mutants are killed. The sixth, OWN6 (the window's first boundary in place of the nearest), survives every nucleus-store test, 467 of them. That exposes a gap in A-4a-C's tests of Work 5.1's rule, outside this card's rows: follow-up A-4a-E-F1.
- **Delivery.** A-4a-C-F2 and A-4a-C-F3 are closed, and so is A-4a-D-F1. A-4a-C-F1 stays open for a spec ruling.
- **Findings.** No defect in this card's work. One follow-up, A-4a-E-F1, for the test gap OWN6 exposes, which lies outside this card's Goal. Six NITs.

## 1. The gate run

- **The extract.** I took the scaffold's `fresh-gate.sh` and `git-env.sh` from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id was `f8ae96608244f1147778f5edb6435e1d107247b5`. Neither file failed to extract, and `$fg` was removed afterwards.
- **The command.** It ran in the foreground of a background shell, on the full tip id, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4a-E`. It started before any other work of this gate. Host load was about 5 to 30 on 16 CPUs, with the mutant runs beside it.
- **The output.** These are the `fresh-gate:` lines and the end of stdout. Stderr was empty (0 bytes).

```
fresh-gate: commit 1a78d8adc4d5ddb82f252dd3985b0d22a38bd2a3
fresh-gate: base f8ae96608244f1147778f5edb6435e1d107247b5
fresh-gate: checks passed (5160 files hashed in 4.80 s)
fresh-gate: 2 file(s) matched through their eol conversion
…
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
advisories ok, bans ok, licenses ok, sources ok
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
…
api-surface: self-test: 235 case(s), 0 failed
STEP api-surface-selftest EXIT=0
api-surface: dependencies and targets of 1 standard-tier crate(s) checked
api-surface: 29 file(s) clean
STEP api-surface EXIT=0
GATE EXIT=0
```

- **Totals.** 107 `test result:` lines, all `ok`, none `FAILED`. 26 "has been running for over 60 seconds" notices appeared, and none of those tests failed. No known load or zombie row occurred, and nothing was re-run. The literal last line of the script's output is `GATE EXIT=0`.

## 2. Scope, base, trial merge and Work 0

- **Scope.** `git diff nucleus/v3-scaffold...1a78d8ad --stat` names six files: `Cargo.toml`, `src/btree/mod.rs`, `src/lib.rs`, `src/page.rs`, `tests/btree_restart.rs` (+1260) and `tests/btree_edges.rs` (+1536). All six are in Touch only. `tests/btree_support/` is unchanged. No protected path is touched.
- **Acceptance lines 5–7**, which I re-ran against the commit objects rather than the worker's worktree:
  - Line 5 (`git grep` over the tip's tree): `timing words: none`.
  - Line 6: `src: doc lines only; Cargo.toml: comment lines only`. I also read every changed line: 13 removed and 13 added, all `//!`, `///` or `#` comments.
  - Line 7: `scope: ok`.
- **The trial merge.** `git merge-tree --write-tree nucleus/v3-scaffold 1a78d8ad` printed one tree (`5d604d2f`) and no conflict, rc 0. The scaffold's 13 changed files since `6a8df3d1` touch no nucleus-store file.
- **Work 0 (a).** `docs/S-STORE.md` is draft 7.27, sha256 `9a4f9ed5…`, at the tip and at the scaffold. No `docs/` file changed between them.
- **Work 0 (b).** I checked each binding the RESULT gives, path:line and signature, at the Base `6a8df3d1`. They are exact: `btree/mod.rs:287` `BTree`, `:303` `TreeEvent` and its variants at `:310`, `:318`, `:321`, `:335`, `:344` and `:356`, `:377` `RestartCause` (`:380`, `:383`), and the methods at `:474`, `:483`, `:501`, `:509`, `:549`, `:600`, `:644` and `:661`; the pool's methods; `HookPoint` `:294`, `:297` and `:319`; and `btree_support` `:410` and `:775`. Work 1 adds two lines to `btree/mod.rs`, so the tip's numbers there are two higher. That is expected, since Work 0 runs first.
- **Work 0 (c).** `python3 -I gate-A-4a-C/tools/mutants.py check` on a fresh extract of the tip printed `checked 103 mutants, 4 bad`. The four bad ones are C16, G11, G39 and G52, none of the card's. The c2 sweep's tool printed `checked 15 mutants, 0 bad`.

## 3. The split card's faithfulness (Works 1–3, rows 12–28 renumbered 1–17)

- **The amended draft is exact.** I applied GATE.md's 25 Old/New pairs in order to the draft (`e9d33938…`). Each Old occurred once, and the result is byte-identical to `split/A-4a-E.amended.local.md` (`4d11490a…`).
- **The card is the split copy.** `cards/A-4a-E.local.md` is byte-identical to `split/A-4a-E.local.md` (`050f7e40…`).
- **Works 1–3.** A line diff against the amended draft's Work section shows only two changes:
  - Work 0 is narrowed as GATE.md §6 directs. (a) is narrowed to §4.1 "Growth", §5.3, §5.4, §5.6 "Restart" and §6.4. (b) keeps the items Works 2–3 use, and adds `poison`, which Work 2.4 reads. (c) is renumbered to rows 1–17.
  - Work 1's "this card's five files" becomes `tests/btree_restart.rs` and `tests/btree_edges.rs` (GATE.md §6).
  - Work 2 (AM-6 and AM-7 included) and Work 3 are verbatim.
- **Rows.** Rows 12–28 are rows 1–17, verbatim apart from their numbers. Old row 15, G47, is row 4, the EQUIVALENT row.
- **RESULT, Acceptance and For the gate** match GATE.md §6's list for card 1:
  - Acceptance keeps lines 1, 2, 5 and 6 of the draft, line 7 over the three paths, line 8 in AM-21's form, and line 9 with the seven Touch entries and this verdict and without the `test -s` clause, then `gate.sh`.
  - Do not keeps no `allow` exception. That is correct, because this card has no `btree_wb_support`.
- **Ruling: faithful.** Nothing of Works 1–3 or rows 12–28 was dropped or changed in substance.

## 4. Work 1: A-4a-D-F1's five sites

Each site carries the card's text exactly; old and new are quoted in the worker's RESULT and in the diff.

- `btree/mod.rs:5–7`: the sentence becomes "Card A-4a-D retired the seed's `tree` and `pool`; the crate root re-exports this module's `BTree`, `Inserted` and `TreeStats`." That is true at `lib.rs`: `pub use btree::{BTree, Inserted, TreeStats};`.
- The "Tests are in" sentence adds `tests/btree_prune.rs` (card A-4a-D), `tests/btree_restart.rs` and `tests/btree_edges.rs`.
- `lib.rs:30`: "No tree uses it yet." becomes "The B+tree (`btree`, cards A-4a-B and A-4a-C) runs on it."
- `page.rs`'s module paragraph becomes "`buf` seals every page it writes and verifies every page it loads: A-3a and A-3c call [`seal`] and [`verify`]." I checked that claim against `buf`:
  - Every `write_at` in `buf` follows a `page::seal`: `reserve.rs:992/1004`, `evict.rs:323/342`, and `step2.rs:502/514`, `:580/591` and `:895/904`.
  - The pool's load verifies what it reads (`pool.rs:1891/1914`, `:2552`).
- `init`'s doc loses only its parenthesis.
- `Cargo.toml`'s comment names `tests/btree_model.rs` and `[[test]] btree_model`. Every key is unchanged.

The other remaining "seed" words in `src/` are provenance, such as "the seed's X-0-F1-F1 hook" and "ports the seed's `check`". They are not false claims, and A-4a-D-F1 did not list them.

## 5. Work 2: `tests/btree_restart.rs` (fixture first)

All five tests use 4096-byte stores, fanout 4, 34 frames and one caller, and a `Steer` with `restart_budget(6)`.

- **`insert_restarts_for_no_frame`** (F2 (b); L6, §5.3, §5.6).
  - Fixture, asserted before T1 starts:
    - The leaf root is LPID 1, full (`free_bytes` 0) and dirty, under the controller's pin.
    - `next_lpid = frames + 8`, and it and `next_lpid + 1` lie under one existing MapLeaf, which is resident.
    - No frame is free. `reserved` equals the epoch-copy reserve. Every other frame is a resident holder.
    - T2 pins every holder, and its `Done` is taken before T1 starts.
    - The two give-back frames are LPID pages other than the root, each with `pins == 1`.
  - Controller: at each `Seen(UnpinWait, Lpid(0))` it probes first, then reads `stats()`, then gives back one pin; a third wait would give back all. The pool fires `UnpinWait` after the waiter is counted and the table mutex is released (`acquire.rs:297–305`), and T1 cannot pass the wait until a pin is given back. So the probe and the `(reserved, unpin_waiters)` readings are deterministic, even though `Pauser::report` does not block.
  - Pass, as the card says, plus: the readings `[(base, 1), (base + 1, 1)]`; `reserved` of `base`, `base + 2` and `base + 2` at `Restart`, `RestartPinned` and `BeforeAlloc`; both plans `{2, true, 1}`; `Allocated [x, x + 1]`; one `RootSplit`; `unpin_waiters` 0 at the end; the root LPID unchanged; `leak_check` over the spares.
- **`insert_releases_frames_its_retry_does_not_need`** (G27).
  - N is MapLeaf 1, made by S3's `make_mapleaf`, cold after `evict_all`, so it maps no dirty page. The root's MapLeaf is resident, and the root is clean.
  - At the first `RestartPinned`, on T1's thread, E splits the root, then inserts fillers into the leaf T1's key routes to while that leaf still has room for T1's cell. E's own oracle is `leaf_free < cost`, and the test asserts it.
  - The retry's plan is `{1, false, 2}`. `BeforeAlloc` reads `[(2, 2), (1, 1)]`, and there is one `Restart`, `NeedMapLeaf(1)`.
- **`retry_releases_an_unneeded_dirty_mapleaf_pin`** (G02).
  - The fixture: `L` = 1 (four maximum cells), `A` = 2 (an empty leaf), the root `P` = 4 under MapLeaf 1, and `next_lpid` 9 under MapLeaf 2. `M_L` = 0, which covers neither `P` nor `next_lpid`.
  - After `evict_all`, `L` and `P` are reloaded, and `P` is dirtied with an empty `rewrite`. The test asserts `L` clean, `P` dirty, `M_L` resident and `N` cold.
  - The nested insert at `RestartPinned` leaves T1's leaf with room. The whole tree log is asserted: one restart, `NeedMapLeaf(2)`, then a FIT, with no `PlanReady` and no `BeforeAlloc` after it.
  - The reading at `FirstMutation` is `[Ok(0)]`. Under G02 it is `[Ok(1)]`, which also shows that L5 pinned `M_L` and the restart kept it.
- **`split_creation_finds_a_live_page`** (G29).
  - The fixture: `a` = 3 freed with `free_lpid` and truly free; `b` = 4, resident and live (a tree root), released with `release_lpid`; `(next_lpid, free) = (5, 2)`; both MapLeafs resident.
  - The pool hook is the card's, with the exact mark text.
  - Pass: `Corrupt`; `Allocated [3, 4]`; one `CreateReady`; the record `Some(Some(DataCorrupted))`; a broadcast; a later `get` returns `Stopped(DataCorrupted)`.
- **`alloc_drops_held_pins_it_took_nothing_under`** (G28; AM-7).
  - The layout: `s` = 5, `c2` = 6 and `c1` = 9; `H2` = MapLeaf 1 and `H1` = MapLeaf 2; `next_lpid` 11 under `H1`.
  - Every LPID's bit is asserted: only `c2` and `c1` are free. Both MapLeafs are cold, and the root and its MapLeaf are resident.
  - The two `RestartPinned` readings are `(Ok(1), Err(no frame))` and then `(Ok(1), Ok(1))`. The worker reported the first one's `Err` as a judgment call; it is right, because `H1` has no frame then.
  - The free at the second `RestartPinned` answers `Ok(true)`, so `H2` stays resident.
  - `Allocated` is `[5, 6]` with `own_pins(H1)` 0. The restarts are `[NeedMapLeaf(1), NeedMapLeaf(2)]`, which is A-4a-C-F1's reading, and the RESULT reports it. `c1` is still free afterwards, and `leak_check` counts the spares.

## 6. Work 3: `tests/btree_edges.rs` (fixture first)

- **The oracle is the test's own.** It reads cell costs as `4 + 6 + k + v` and inner costs as `4 + 10 + len`. These equal `page::leaf_cell_cost` and `page::inner_cell_cost` (`SLOT` 4, `LEAF_HDR` 6, `INNER_HDR` 10). The test calls nothing in `plan.rs`, `prune.rs` or the pool's sizing for a number it asserts.
- **`split_point_edges`.** Each case's predicate (`Edge::holds`) is the card's sentence, plus a guard that it discriminates:
  - BAL-TIE: no in-window boundary, and `balanced_right == balanced + 1`.
  - GROUP-TIE: exactly two in-window boundaries at equal distance, where the left-tie choice is the first, the right-tie choice is the second, and `balanced ≠ first`.
  - WIN-LO and WIN-HI: one boundary, with `l == ⌈T/3⌉` or `l == ⌊2T/3⌋`, the only in-window one, chosen, and `≠ balanced`.
  - THIRD-LO and THIRD-HI: `T mod 3 ≠ 0` (or `2T mod 3 ≠ 0`), the boundary at `⌊T/3⌋` (or `⌈2T/3⌉`), room on both sides, nothing in the window, and `balanced ≠ b`.
  - LEFT-ROOM: `l` in the middle third, `l + Q > U`, the right half with room, nothing in the window, and `balanced ≠ b`.
  - The insert is made only after the solver's cells satisfy the predicate, `T > U`, and the root's free space is below the new cell's cost.
  - Pass: the left and right pages hold exactly the oracle's cells. The separator is the oracle's shortest. The plan is `{2, true, 1}`, with one allocation. The `walk`, `check()` (height 2, three pages), the root LPID, `next_lpid + 2`, no restart and `leak_check` all hold.
  - Every case ran at all five page sizes (stderr `ran at [4096, 8192, 16384, 32768, 65536]`), and 4096 is asserted for each.
- **`split_cascades_two_nonroot_levels`.** The fixture is read back from the built pages before the insert:
  - Height 4. `P` is one byte short of `inner_cost(s1)`, and `G` is one byte short of `inner_cost(ℓ2)` but holds at least `inner_cost(s1)`.
  - `P`'s separators are all `ℓ2` bytes. `L` is `P`'s right-most child and `P` is `G`'s.
  - `ℓ1 ≤ ℓ2 − 2`, and the oracle's split point is 2 with `|s1| = ℓ1`.
  - `P`'s list with `(L, s1)` passes `U`, and A-2's balance, the test's `inner_point`, picks an `ℓ2` separator. It cannot pick `(L, s1)`, the last cell, since the middle lies in `1..=n−2`.
  - `G`'s list with `(P, up_P)` passes `U`, and the root absorbs `up_G`.
  - Pass: `New`. `one_plan` is `{3, false, 4}`. One `Allocated` has three LPIDs, each reached, with `pages()` grown by exactly 3 (`pages()` refuses a page it reaches twice). Also asserted: `next_lpid + 3`, height 4, the root LPID unchanged, the cell structure through `l2`, `l1` and `l0` as the oracle gives it, `walk`, no poison, and `leak_check`. All five sizes ran.
- **`split_absorbs_into_a_parent_with_a_hole`.** The rewrite is `inner_remove(1)` followed by `inner_insert(1, child, s′)`, where `s′ = shortest(sep0, sep2)` is two bytes and orders strictly between its neighbours.
  - `F` and `H` are read back through `page::free_bytes` and `page::hole_bytes` and asserted equal to the solver's.
  - `|s| = a` is asserted, and `F < C ≤ F + H` holds for both absorbing runs, `C = F + 1` and `C = F + H`. The control's `C = F + H + 1` is asserted too.
  - My arithmetic agrees. The list fits after the rewrite iff `C ≤ U − (n−1)(14+l) − 16 = F + 10 + l = F + H`.
  - Pass: `{1, false, 2}`, one LPID and height 2 for the absorbing runs, and `{3, true, 2}`, three LPIDs and height 3 for the control. In every run, `pages()` grows by the LPIDs taken, and `walk`, `check()`, the root LPID and `leak_check` hold. All five sizes ran.
- **`one_plan`** accepts several `PlanReady` events if all are equal, because the hole and cascade inserts may restart once at some sizes for their allocation's MapLeaf. This is the worker's judgment call. It weakens nothing: the plan is the card's, `Allocated` is asserted to fire exactly once, and the kills happen after `Taken`.

## 7. Threads, Limits and the Interim Acceptance rule

- **Threads.** `insert_restarts_for_no_frame` is the only threaded test.
  - At each `UnpinWait`, T1 holds nothing. The hook's doc says so, and the probe confirms it in the build. While T1 waits, the controller makes only a `probe` (a try), `stats()` (a table read) and the drop of one pin, which is the card's give-back.
  - Every other hook runs on the operation's own thread. At `RestartPinned` (after `path.clear()` and `gate = None`; `op.rs` `restart`), it holds its kept pins only, and may run nested gated inserts and `free_lpid`. At `BeforeAlloc`, `FirstMutation` and `Allocated`, it makes table reads only.
  - The controller records, then `release_all`, clears T2's pins, joins T1, and asserts after the scope.
- **Repeat runs.** On the pristine build, 300 runs of the whole `btree_restart` binary (parallel test threads) and 100 runs of `insert_restarts_for_no_frame` alone had 0 failures.
- **Limit 3.** No timing word or environment read appears; every bound is a count; every wait is on an event or a join. The code-rule scan found no `unsafe`, `allow` or TODO in either file, and no `unwrap`, `expect` or `panic!` outside a `#[test]` fn. The exception is one `assert!` in the helper `one_plan` (NIT-4).
- **Limit 4.** Each new test ran alone on the pristine debug build with the gate run beside it:

  | test | time |
  |---|---|
  | `insert_restarts_for_no_frame` | 0.042 s |
  | `insert_releases_frames_its_retry_does_not_need` | 0.024 s |
  | `retry_releases_an_unneeded_dirty_mapleaf_pin` | 0.029 s |
  | `split_creation_finds_a_live_page` | 0.021 s |
  | `alloc_drops_held_pins_it_took_nothing_under` | 0.023 s |
  | `split_cascades_two_nonroot_levels` | 0.677 s |
  | `split_absorbs_into_a_parent_with_a_hole` | 1.468 s |
  | `split_point_edges` (exempt) | 15.090 s |

- **The Interim Acceptance rule.** No Acceptance line takes `cargo test`'s stdout. Lines 1–3 run `cargo test -q` bare, lines 4–7 end in an `echo` or a `git`/`grep` test, and line 8 is `gate.sh`. So no line is weak. My own runs of the two binaries printed `5 passed` and `3 passed`.
- **Rule 8.** The diff contains no `systemd-run`, bus socket or process spawn.
- **Host smoke.** The card has no `## Host smoke` section, so there was nothing to run.

## 8. Mutation evidence

**Method.** Each mutant ran on its own fresh `git archive 1a78d8ad nucleus/v3 nucleus/v2 | tar -x -m` extract, with the A-4a-C gate's `mutants.py` edit text verbatim (`apply` refuses an old text that does not occur exactly once). Each ran against a copy of a pristine target with nucleus-store's fingerprints, deps and test binaries deleted. I ran both new binaries whole, with no fail-fast, at `CARGO_BUILD_JOBS=4` and three at a time, and deleted the extract and target afterwards. I kept each mutant's diff against the pristine source. These are the card's 17 rows, which are exactly the 17 survivors in the A-4a-D REWORK verdict's §8 table (`c913c3df`; G44 was already caught there): the card's "survivors re-run". The card's `src/` change is doc comments only (Acceptance line 6), so no engine function changed, and the sweep's object is those survivors.

| row | mutant | result | failing test, line, message |
|---|---|---|---|
| 1 | G04 NOFRAME-WAITS-UNDER-LATCH | caught | `insert_restarts_for_no_frame`, btree_restart.rs:487: probes `[Ok(false), Ok(false)]`, expected `[Ok(true), Ok(true)]` |
| 2 | G61 NOFRAME-RESERVES-ONE | caught | `insert_restarts_for_no_frame`, :498: restarts `[(NoFrame, false), (NoFrame, false)]` |
| 3 | G27 L6-EXTRA-KEPT | caught | `insert_releases_frames_its_retry_does_not_need`, :725: `[Ok((2, 2)), Ok((1, 2))]`, expected `[.., Ok((1, 1))]` |
| 4 | G47 L6-RESTART-ON-NONE-ONLY | **EQUIVALENT** | Run: survives both binaries (`3 passed`, `5 passed`). Its diff is the one-arm edit. Reading: `try_reserve_with_inner` (pool.rs:2150–2157) maps `Acquired::None` and `FlipPending` to `Ok(None)`. `StoreError::Restart` is built only in `restart_or_wait` (:1837), whose callers are the pin paths (:1768, :1808) and `reserve_with_inner` (:2110). `acquire.rs` and `evict.rs` call no pin and no load. So L6's `Err(Restart(_))` arm is dead on this code. |
| 5 | G02 KEEP-UNNEEDED-DIRTY-PIN | caught | `retry_releases_an_unneeded_dirty_mapleaf_pin`, :867: `[Ok(1)]`, expected `[Ok(0)]` |
| 6 | G29 EXISTS-ACCEPTED | caught | `split_creation_finds_a_live_page`, :1021: `Stopped(InternalError)` in place of `Corrupt` |
| 7 | G28 A2-KEEPS-ALL-HELD | caught | `alloc_drops_held_pins_it_took_nothing_under`, :1207: `Some(Ok(([5, 6], 1)))`, expected `… 0` |
| 8 | G12 LEAF-POINT-BALANCED-LE | caught | `split_point_edges`, btree_edges.rs:846: "BAL-TIE at 4096: the left page holds the oracle's first 2 cells" |
| 9 | G13 GROUP-NEAREST-LE | caught | `split_point_edges`, :846: "GROUP-TIE at 4096 … first 2 cells". Also `split_cascades_two_nonroot_levels`, :1192: plan `{1, …}` in place of `{3, …}`, since `L`'s two boundaries tie. |
| 10 | G14 WINDOW-LO-OPEN | caught | `split_point_edges`, :846: "WIN-LO at 4096 … first 3 cells" |
| 11 | G15 WINDOW-HI-OPEN | caught | `split_point_edges`, :846: "WIN-HI at 4096 … first 3 cells" |
| 12 | G16 WINDOW-ROOM-LEFT-OFF | caught | `split_point_edges`, :846: "LEFT-ROOM at 4096 … first 3 cells" |
| 13 | G18 THIRD-LO-FLOOR | caught | `split_point_edges`, :846: "THIRD-LO at 4096 … first 4 cells" |
| 14 | G19 THIRD-HI-CEIL | caught | `split_point_edges`, :846: "THIRD-HI at 4096 … first 2 cells" |
| 15 | G59 TAKEN-NOT-ADVANCED | caught | `split_cascades_two_nonroot_levels`, :1207: `Corrupt("page Lpid(61) is reachable more than once")` |
| 16 | G60 CASCADE-PROPAGATES-LEAF-SEP | caught | `split_cascades_two_nonroot_levels`, :1187: `Internal("plan/apply drift: an ancestor no longer absorbs what its copy did …")` on a valid insert |
| 17 | G01 RAW-FREE-ABSORB | caught | `split_absorbs_into_a_parent_with_a_hole`, :1484: "at 4096, C = F + 1: the plan", `{3, true, 2}`, expected `{1, false, 2}` |
| — | G44 PLAN-MARKS-IGNORED (A-4a-C-F3 (b), re-confirmed) | caught | `tree_model_prune`, btree_prune.rs:202: "plan/apply drift: the leaf root's separator differs from the plan's". It survives the two new binaries, as expected. |

**My own.** Each is in `~/.cache/nv3-review/gate-A-4a-E/tools/own_mutants.py`, in the same form.

| mutant | edit | result | failing test, line, message |
|---|---|---|---|
| OWN1 NOFRAME-RESERVE-BEFORE-RELEASE | `restart` makes the `NoFrame` reservation before `path.clear()` and `gate = None` (§5.3, §5.6) | caught | `insert_restarts_for_no_frame`, :487: probes `[Ok(false), Ok(false)]` |
| OWN2 NOFRAME-RESERVES-EXTRA | `while reserved.len() <= frames_wanted` | caught | `insert_restarts_for_no_frame`, :486: waits 3, expected 2 |
| OWN3 EXISTS-RELEASES-BEFORE-MARK | L8 (1)'s `Exists` arm drops the live page's pin before returning `Corrupt` (§9.2: mark before release) | caught | `split_creation_finds_a_live_page`, :1032: record `Some(None)`, expected `Some(Some(DataCorrupted))` |
| OWN4 EXEC-PROPAGATES-CHILD-SEP | the execution carries the child's separator up from a splitting non-root ancestor, while the plan is unchanged (G60's execution-side twin) | caught | `split_cascades_two_nonroot_levels`, :1222: `check()` "page Lpid(62): separator at cell 0 below the subtree bound" |
| OWN5 EXEC-ABSORB-RAW-FREE | the execution's absorb refuses unless contiguous free fits the cell, while the plan is unchanged (G01's execution-side twin) | caught | `split_absorbs_into_a_parent_with_a_hole`, :1478: "C = F + 1: the insert: Err(Internal(plan/apply drift …))" |
| OWN6 WINDOW-FIRST-NOT-NEAREST | `leaf_point` takes the first in-window group boundary, not the one nearest the midpoint (`if diff < nearest` → `if nearest == usize::MAX`) | **UNCAUGHT** | It survives `btree_restart`, `btree_edges`, `btree_split` and `btree_model`, then the whole `cargo test -p nucleus-store`: 43 `test result:` lines, 467 passed, rc 0, 980 s. It is not equivalent; see A-4a-E-F1 for a 4096-byte leaf on which the rule and the mutant pick different points. It lies outside this card's Goal. |

Every mutant ran on an extract, and the worker's worktree was never edited: `git status` there is clean, and its HEAD is the tip.

## 9. Delivery status of the follow-ups this card carries

- **A-4a-C-F2: closed.** Each part was delivered as follows:
  - (a), and the G30 and G31 parts of (d), at A-4a-C's rework (`a526b66c`).
  - (b): G04, G27 and G61 are killed here, and G47 is EQUIVALENT (row 4). That is OQ-3's "three kills and one equivalence".
  - (c): G02, killed.
  - (d): G29, killed.
  - (e): G28, killed, on AM-7's two-MapLeaf fixture.
- **A-4a-C-F3: closed.** Each part was delivered as follows:
  - (a) at A-4a-C's tall phase.
  - (b): G12, G13, G14, G15, G16, G18 and G19 are killed here. G44 is still killed by A-4a-D's `tree_model_prune`, re-confirmed on this tip.
  - (c): G59 and G60, killed.
  - (d): G01, killed now rather than at A-4b, as the card's Goal and QUEUE take it.
- **A-4a-D-F1: closed.** The five stale seed references are replaced by the card's text (§4).
- **A-4a-C-F1: open**, for a spec ruling (P or the owner). It is unchanged and not resolved here.
  - `alloc_drops_held_pins_it_took_nothing_under` is written on its reading: it asserts the two restarts, `NeedMapLeaf(H2)` then `NeedMapLeaf(H1)`, and frees `s` at the second `RestartPinned`.
  - A ruling that widens L1, or lets one restart pin every MapLeaf an allocation needs, changes that count. The card that applies the ruling must then move the hook's trigger and the restart assertion, and keep the kill. The test's doc and the card's Notes say so.

## 10. NITs

- NIT-1: `btree_restart.rs:407–424`. The loop that asserts the two give-back frames is there twice, verbatim.
- NIT-2: `btree_restart.rs:628–629`. The comment says E's fillers "sort after the root's fourth cell and before T1's key". They end in 6, 7 and 8, and T1's key ends in 5, so they sort after T1's key and before the splitting key, 9. The fixture is right, and only the comment is wrong.
- NIT-3: `btree_restart.rs:224–227`. The doc quotes §5.6 "Restart" as saying the restart "reserves holding nothing". S-STORE 7.27 has no such words: §5.6 says the restart "releases its latches and the gate, pins what it needs …", and the hold-nothing reservation is `op.rs`'s comment. The other cited sentences are in the spec.
- NIT-4: `btree_edges.rs:381–392`. `one_plan` is a helper that `assert!`s, where Limit 3 says helpers return `Result`. Its doc's reason, "a restart is made before the plan's reservation", is also inexact, since L7's `NeedMapLeaf` restart follows L6's reservation. It is test code, and the assertion only makes the test stricter.
- NIT-5: `lib.rs:30`. The new sentence is not re-wrapped: the line is 88 columns, where the bullet wraps at about 78.
- NIT-6: Work 5 says each mutant runs on a fresh extract. The implementer ran them in its worktree and reverted, as its RESULT's judgment call says. I re-ran all 17 on fresh extracts with the same outcome, so no evidence is missing.

## Follow-ups

**A-4a-E-F1** (tests only, tier R; for the next card that edits `tests/btree_edges.rs` or `tests/btree_split.rs`, such as A-4b, or a small test card; P tests).

- **The gap.** A-4a-C's Work 5.1 rule, as `plan.rs`'s module doc and `leaf_point` state it, has a leaf split take "the boundary nearest the byte midpoint, ties to the left" among the group boundaries in the preference window. No test pins the "nearest" part.
  - The doc names `split_prefers_group_boundary` and `split_orders_exhaustive` as the rule's tests.
  - This gate's OWN6 replaces `if diff < nearest` in `leaf_point` (`plan.rs:172`) with `if nearest == usize::MAX`, so the first in-window boundary wins.
  - OWN6 survives the whole `nucleus-store` suite: 43 `test result:` lines, 467 tests, rc 0.
- **It is a real change.** At 4096 bytes (`U` 4052, `Q` 1013), take five one-version cells of costs 1000, 500, 600, 1000 and 1000, the last being the new one, so `T` = 4100. Both boundaries at left shares 1500 and 2100 lie in the window, with room on both sides. The rule picks 2100 (distance 100); the mutant picks 1500 (distance 1100). The 1000-byte cells fit within `K_MAX` 334 and `V_INLINE` 669, for example with a 324-byte user key.
- **Why the existing tests miss it.**
  - `split_orders_exhaustive` uses two user keys, so there is one boundary.
  - `split_prefers_group_boundary` places one boundary at a time.
  - This card's seven cases each have at most one in-window boundary, or, in GROUP-TIE, two at equal distance.
- **Why it matters.** §6.4 only says a split "should prefer a group boundary within the middle third", so the mutant breaks no spec sentence. It does break the engine's own rule, which fixes the on-disk layout and P-SPLIT's balance, and it makes the doc's claim of coverage untrue.
- **To close it:** add a case **NEAREST** to `split_point_edges`. It needs two in-window boundaries at different distances from `T/2`, the farther one first, and the byte-balanced point different from both. Assert it by the test's own oracle at every page size where the solver finds one, 4096 included, and name it in `plan.rs`'s doc. The case must kill OWN6.
- **This is not this card's defect.** The card's Goal names exactly G12–G16, G18 and G19 for Work 5.1, and all seven are killed.
