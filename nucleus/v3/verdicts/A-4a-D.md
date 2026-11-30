Card: A-4a-D
Class: impl
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 7488cc13-4818-4130-973e-400aeb25bff4 (T3 Code review sub-agent, the P gate for A-4a-D, tier R, effort max with the systematic sweep; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, its Acceptance line 8 fix, the GLM 5.4 runner attempts, nor any earlier verdict, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 9afb6ce65780b1f5f199e32c33c9d0503d4b60cd
Mutants: each on its own fresh `git archive 9afb6ce6 nucleus/v3 nucleus/v2 | tar -x -m` extract with a copied pristine target (workspace crates' artifacts removed), named binaries only, whole binaries, no fail-fast: the card's rows 1 INSERT-ERR-NO-POISON -> fault_sweep_read_error (+ fault_sweep_read_corrupt); 2 RESTART-ERR-NO-POISON -> fault_sweep_read_error (+ fault_sweep_read_corrupt); 3 READ-POISONS -> fault_sweep_read_error, fault_sweep_read_corrupt; 4 EVICT-WRITE-ERR-UNMARKED -> fault_sweep_write_error; 5 COUPLING-EARLY-RELEASE -> smoke_insert_get_range_check (+ concurrent_writers_and_readers, big_insert_delete_scan); 6 PRUNE-W-MAX -> tree_model_prune; 7 TOMBSTONE-AS-VALUE -> tree_model_prune; 8 RESERVE-OVER -> no_lpid_leak_small_values (+ the three sweeps' card-W clean run) | A-0's UPSERT-REMOVE-FIRST, LOCATE-NO-RESET, DIRTY-LOST, RECYCLE-OFF retired with the seed | own: O2 PRUNE-W-PLUS-ONE -> tree_model_prune; O3 FAILSTOP-ALL-INTERNAL -> the three sweeps; O4 STOPPED-CLASS-LOST -> the three sweeps; O1 READER-PARENT-EARLY-RELEASE UNCAUGHT by concurrent_writers_and_readers (5 runs), caught by btree_spec's reader_holds_its_parent_against_a_split; O5 SEEK-BOUND-EXCLUSIVE UNCAUGHT on smoke, concurrent, btree_prune (equivalent there; caught by btree_read's get_seek_on_built_trees) | sweep: A-4a-C-F2/F3's 18 open survivors on faults, smoke, concurrent, btree_prune: G44 PLAN-MARKS-IGNORED -> tree_model_prune; G01, G02, G04, G12, G13, G14, G15, G16, G18, G19, G27, G28, G29, G47, G59, G60, G61 UNCAUGHT (still open)
Followups: A-4a-D-F1

## Verdict in brief

**REWORK** on `9afb6ce65780b1f5f199e32c33c9d0503d4b60cd` (base `b40c8fc9`; the scaffold is now `9d937c43`).

- **The fresh gate passes: `GATE EXIT=0`, 103 `test result:` lines, all `ok`.**
- **RW-1 (blocking): the branch does not merge into the scaffold.** A trial merge with `9d937c43` conflicts in `src/lib.rs`'s seed status. A-3c-C-C deleted the `buf` bullet's "no step 2's map phase" clause, and this card rewrote the two bullets around it. `buf/mod.rs` merges cleanly. With the conflict resolved by keeping both edits (section 2), `cargo test -q -p nucleus-store` passes: 40 binaries, 431 passed, 0 failed on the merge. So the rework is the rebase and nothing else.
- **The work is otherwise sound.**
  - The retirement matches Work 1.
  - The six seed files are disposed of test by test as Work 2–3 say, and Work 0's successors exist.
  - The four rewritten files and `btree_prune.rs` match Work 2–4.
  - No `btree` code changed.
  - Acceptance lines 8 (as fixed) and 9 pass on a fresh clone.
  - All 8 card mutant rows are caught at the named tests, and so are three of my five own mutants.
- **Rulings** (section 4). The orchestrator's line 8 fix keeps the line's intent. Work 0(a)'s STOP condition (S-STORE 7.27, §9.2 changed) is cleared on content. The sweeps' 192-insert W is accepted: the card's 48-insert W makes no device call on this build.
- **One follow-up**, A-4a-D-F1: stale seed references in files the card kept out of reach.
- **A-4a-C-F2/F3:** this port narrows A-4a-C-F3 (b) by one. `tree_model_prune` now kills G44 PLAN-MARKS-IGNORED. The other 17 open mutants survive this card's tests and stay open for A-4a-E.

## 1. The gate run

- **The extract.** I took the scaffold's `fresh-gate.sh` and `git-env.sh` from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id is `9d937c43da9a357febd91cf38df2387f80fc11a5`. Neither file failed to extract, and `$fg` was removed afterwards.
- **The command.** It ran on the full tip id under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4a-D`, from 02:08:09 to 02:43:24. Host load was 9–46 on 16 CPUs: other sessions' gates, and this gate's trial-merge test and mutant runs beside it.
- **The output.** stdout without the test lines; stderr was empty:

```
fresh-gate: commit 9afb6ce65780b1f5f199e32c33c9d0503d4b60cd
fresh-gate: base 9d937c43da9a357febd91cf38df2387f80fc11a5
fresh-gate: checks passed (5148 files hashed in 1.64 s)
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

- **The tests.** 103 `test result:` lines, all `ok`: 1172 passed, 0 failed, 1 ignored. The wrapper's exit status was 0.
- **No re-run.** No known load row, zombie row or SIGTERM appeared.
- **The 60-second notices** name `big_insert_delete_scan` (no bound under Limit 7) and other cards' harness and model tests. None names a bounded test of this card.
- **Acceptance lines 1–7.** The `test` step (`cargo test -q --workspace`) covers lines 1–6. The `wasm32` step (`-p nucleus-env -p nucleus-store`) covers line 7. Lines 8 (as fixed) and 9 pass on a fresh clone (ruling 1).

## 2. RW-1: the trial merge with `9d937c43`

**The merge.** I made a `--no-local` clone, checked out `card/v3-A-4a-D` at `9afb6ce6`, and ran `git merge --no-ff` of the fetched scaffold, `9d937c43`. It stops with `CONFLICT (content): Merge conflict in nucleus/v3/crates/nucleus-store/src/lib.rs`. `buf/mod.rs` and every other file auto-merge.
- The scaffold side is A-3c-C-C. It reduced the `buf` bullet's tail, "no step 2's map phase (§13): A-3c-C-C, on the reserve's frames and the image-record list card A-3c-C sets apart and opens; no `write_guard` (§5.6): A-7a;", to "`write_guard` (§5.6): A-7a;".
- This card's side rewrote the lines just before that tail (the old "pool:" bullet, now "`buf` (card A-3c): …") and just after it (the "latch scope" bullet).
- `merge-card.sh` runs a plain `git merge --no-ff` under `set -e`, so it would stop on this conflict. The card cannot merge as it stands.

**The fix.** Rebase onto `9d937c43`, or merge it into the branch, whichever the orchestrator's process prefers. Keep both edits. The resolved lines (`lib.rs` seed status, from "no current page map" to "A-4c's tracker checks;") read:

```
//!   no current page map behind its `CurrentRef` in a pool built with
//!   `Pool::new` (card A-3c builds one for `Pool::with_writeback`); no
//!   `write_guard` (§5.6): A-7a;
//! - latch scope (§5.3 "No latch escapes a call"; §5.6's restart rule):
//!   `buf` leaves both to its callers (its blocking `pin` may read a page,
//!   so a caller under latches uses it only where §5.3 allows a read), which
//!   A-4c's tracker checks;
```

**The merge's tests.**
- I committed that resolution in the scratch clone (merge `db2efed7`, never pushed) and extracted it with `git archive` (`nucleus/v3` and `nucleus/v2`). Then I ran `cargo test -q -p nucleus-store` on it with a copy of the runner's target: exit 0, 40 `test result:` lines (40 binaries), 431 passed, 0 failed, 0 ignored, at a host load of 9–46.
- The merge brings in no new user of the retired seed (Work 0(c)'s grep on the merge: only `nucleus-store` names `nucleus-store`).
- The re-gate needs only a range-diff showing the card's commits carried over unchanged apart from this resolution, and a fresh gate on the new tip.

## 3. Scope, base and Work 0

- **Scope.** `git diff nucleus/v3-scaffold...9afb6ce6 --stat` lists 12 files, all in Touch only, +1700 −3329:
  - **deleted:** `src/pool.rs`, `src/tree.rs`, `tests/model.rs`, `tests/check.rs`;
  - **modified:** `src/lib.rs`, `src/store.rs`, `src/buf/mod.rs` (the one sentence), and `tests/smoke.rs`, `big.rs`, `concurrent.rs`, `faults.rs`;
  - **added:** `tests/btree_prune.rs`.

  Nothing under `src/btree/` or `tests/btree_support/` changed, and no protected path. Six commits sit linearly on `b40c8fc9`, and the worktree is clean.
- **Work 0(b).** The successors are on the base:
  - `insert` (`src/btree/mod.rs:600`) and `Inserted` (`:270`);
  - in `btree_model.rs`: `tree_model_exact` (`:308`) and `split_without_retained_ancestor_refused` (`:518`);
  - in `btree_check.rs`: the five ports, under the seed's names (`:128`, `:142`, `:161`, `:214`, `:266`), and later tests after them.
- **Work 0(c).** On a fresh clone of the tip, `grep -rn` over `crates/`, `spikes/`, `bench/` and `xtask/` finds `MemStore` and `PageStore` only in `spikes/e0-btree` itself and in `spikes/e1-arm-b` and `e1-arm-c`. Those two import them from `e0_btree::store`, not from `nucleus_store`. No crate but `nucleus-store` itself names `nucleus-store`.
- **Work 0(a).** See ruling 2.

## 4. Rulings

**Ruling 1: the orchestrator's fix to Acceptance line 8 keeps the line's intent.**
- **What changed.** Against the backup (`~/.cache/nv3-review/A-4a-D.card.pre-L.md`), the only change is the second grep's last alternative: `tree::\{` became `(^|[^[:alnum:]_])tree::\{`.
- **The intent.** No re-export or import of the seed module `tree` remains: `pub use tree::{BTree, TreeStats};`, `crate::tree::{…}`, `nucleus_store::tree::{…}`.
- **The new pattern still matches every such form**, at a line start or after any non-identifier character. I checked it:
  - on the base's `lib.rs:164`, `pub use tree::{BTree, TreeStats};`, it fires;
  - on a probe of `use crate::tree::{A}`, `use nucleus_store::tree::{B}`, a bare `tree::{C}`, `use super::tree::{D}` and `(tree::{G})`, it fires on all five;
  - it excludes only names that end in `tree` (`btree::{`, `e0_btree::{`), which cannot name the seed module.
- **The old pattern.** On the tip it printed exactly six lines, each a `use nucleus_store::btree::{…};` in a file this card may not edit and that was already on the base:
  - `tests/btree_support/mod.rs:26`;
  - `tests/btree_model.rs:28`;
  - `tests/btree_read.rs:44`;
  - `tests/btree_create.rs:51`;
  - `tests/btree_split.rs:59`;
  - `tests/btree_spec.rs:67`.

  So the runner's `pass: false` came from the card's line alone.
- **The fixed line exits 0** on a fresh `--no-local` clone of `9afb6ce6`, and so does line 9.

**Ruling 2: Work 0(a)'s STOP condition is cleared on content.**
- **The condition.** The tip and the scaffold carry S-STORE draft 7.27 (sha256 `9a4f9ed5…`). The card names 7.25 (`246ecc38…`, matched at `e35d5ab5`), and its STOP rule fires on a change to §6.5's first paragraph, §9.2 or §10.1–§10.3.
- **What changed.** §6.5 (whole) and §10.1–§10.3 are byte-identical between `e35d5ab5` and the tip. §9.2 changed in four places, by word diff:
  1. A background job's step (drop walk, GC sweep) is excepted for a 53200 from the height bound.
  2. A new bullet, "A restart is no failure": no mark for a restart, and XX000 if one is represented as an error value.
  3. A new bullet, "A tree too tall for a background step".
  4. Item 3 gained a test-seam rule for waits on a marked store.
- **None touches what this card's tests judge.**
  - Those are an insert (a gated tree mutation), a dirty eviction (gated, "every dirty eviction") and a client read (never poisons).
  - Bullet 2 is about the restart outcome itself. An I/O error or XX001 raised by a restart's load inside a gated insert still poisons under §9.2's first bullet ("whether or not the operation has mutated a page yet"). That is what row 2 and the read sweeps pin.
- **Precedent.** The A-4a-B gate cleared the same 7.25 → 7.27 move on the same grounds.
- **For the card's author.** The card names 7.25. S-PI moved S-STORE to 7.27 on 2026-11-28 (`d7dbb092`), and the card's own base, `b40c8fc9` (2026-11-29), carries it. The worker continued past the literal STOP and reported it as ESCALATE 1, rather than stopping.

**Ruling 3: the sweeps' W of 192 inserts is accepted.**
- **The card's W makes no device call.** Work 3 pins W at 48 inserts "so the pool evicts on most ops". On this build, the 48-insert W grows a tree of 17 pages, which stays resident in 34 frames with its MapLeafs. I measured it with a probe test in a scratch extract of the tip (deleted): 71 ops, height 3, 17 pages, `R = 0`, `Wc = 0`, and no op makes a device call. On it, `1..=R` and `1..=Wc` are empty, and the card's mutant rows 1–4 could not be caught.
- **What the worker did.** It kept every other parameter of W: page size, frames, fanout, the 300-byte prefix, 300–600-byte values, the `get` after every second insert, and the fixed-seed shuffle. It raised the insert count to 192 (Limit 7 forbids lowering a count, not raising one). It kept the card's 48-insert W as `card_workload`, which every sweep runs first, asserting its height 3.
- **The 192-insert W.** 287 ops, height 3, 61 pages, `R = 125` (91 in inserts, 34 in gets), `Wc = 146`. The first device call is in op 116, and from there 111 of the 171 ops make one. Rows 1–4 are caught on it.
- **Ruling.** The card's own clause about height ("a correct build that gives another height is an ESCALATE ..., not a change to W") is not triggered: the height is 3 on both. This is the smallest change that restores Work 3's stated purpose, so I accept it.
- **For any later card that reuses W:** take 192.

## 5. Work 1: the retirement

- **`store.rs`.**
  - `PageStore` and `MemStore` are deleted, with their docs, the `Mutex` import and the module-doc bullets about them.
  - The module doc is now "The page id and the crate's error type …".
  - `PageId`'s doc is Work 1's sentence verbatim.
  - `StoreError` keeps every variant, `OutOfRange` included.
  - `PoolStarved`'s doc also loses "the seed `pool` found every frame pinned across two clock sweeps, and" (NIT-3).
- **`lib.rs`.**
  - `pub mod pool;`, `pub mod tree;` and `pub use pool::BufferPool;` are gone, and `pub use store::{PageId, StoreError};` is as Work 1 says.
  - `BTree`, `Inserted` and `TreeStats` are re-exported from `btree` on three lines instead of Work 1's braced line, to dodge the old line 8 (NIT-1).
  - The "`page`'s slotted body …" bullet keeps the slotted body and `store`, drops the tree invariants (T-ORDER, T-COUPLING, T-ATOMIC), and says card A-4a-D retired `pool` and `tree`.
  - In "Seed status", the clauses that name row A-4a's cards are deleted. The "pages neither sealed nor checked" and "the tree:" bullets go whole, since their subject was the seed tree. The `ids`, `buf` and `latch scope` bullets lose their seed clauses and keep A-3c's, A-3c-C-B's, A-3c-C-C's, A-7a's, A-7b's, A-4b's and A-4c's. The `btree` bullet loses its last clause, "the seed `tree` and `pool` remain until A-4a-D".
- **`buf/mod.rs`.** Exactly Work 1's sentence: "The B+tree (`btree`, cards A-4a-B and A-4a-C) runs on this module."
- **Code-level rules.** No new non-test code, no `unsafe`, no `allow` and no TODO. The deleted pub items have no user (Work 0(c)), and `api-allowlist.txt` names none of them.

## 6. The ports, against Work 2–4 and the seed

Each port keeps the seed test's counts and oracle, in the versioned form the card pins.

| seed test (file) | disposition | checked |
|---|---|---|
| `smoke_insert_get_range_check` (smoke.rs) | ported, `smoke.rs:90` | 5,000 keys, values `[(i % 251); i % 300]` at ts 2; `newest_at(u, u64::MAX − 1)` of each; the walk over `[1000, 2000)` equals the model; `check()` pages ≥ 60, height 2..=4; tombstones of the even keys at ts 3; even keys absent, odd as before; the full walk's newest-per-key view; `check()`, `leak_check`. 8 KiB, 64 frames, fanout 510. |
| `big_insert_delete_scan` (big.rs) | ported, `big.rs:117` | the seed's stream and seed, 200,000 keys, 0–300-byte values, 50,000 tombstones (a repeat gives `Identical`, as the seed's second delete removed nothing); the walk holds every version and every distinct tombstone, and its newest-per-key view equals the model; every 997th key; height ≥ 3, pages > 2,000, fill < 1; `leak_check` added. |
| `concurrent_writers_and_readers` (concurrent.rs) | ported, `concurrent.rs:338` | 512 frames for 12 callers (`F_min(12)` = 364); 8 writers over `k % 8`, ts `1 + t + 8·seq`; three rounds of tombstone, new version or `newest_at`; 4 readers over fixed-seed windows until the stop flag (set after the writers' joins, and by a drop guard on every path out), asserting strictly ascending entry keys and values that decode and agree with their key, writer and sequence; at the end each own key reads as its model, `check()`, `leak_check`, no mark. No barrier, sleep or `E0_TRACE`; every thread returns a `Result` and the test asserts after the joins. |
| `sequence_matches_btree_model` (model.rs) | retired | `tree_model_exact` (`btree_model.rs:308`) |
| `split_without_retained_ancestor_is_corrupt` (model.rs) | retired | `split_without_retained_ancestor_refused` (`btree_model.rs:518`) |
| check.rs's five | retired | `btree_check.rs`'s ports of the same names |
| `fault_sweep_read`, `fault_sweep_write` (faults.rs) | succeeded | `fault_sweep_read_error`, `fault_sweep_read_corrupt`, `fault_sweep_write_error` (§9.2) |
| `faults_no_page_leak_small_values` (faults.rs) | ported | `no_lpid_leak_small_values`: 12,000 16-byte keys and values, a new version after every fifth insert and a tombstone after every seventh, at the next ts; `check()`, the newest-per-key view, `leak_check` (exact, where the seed bounded). No flush-and-reopen leg before A-7d's open (the file doc says so). |
| `fault_sweep_allocate` (faults.rs) | retired | LPID allocation does no I/O (`buf/lpids.rs`'s module doc; A-3c Work 5) |
| `faults_pool_starved_mid_split` (faults.rs) | retired | at or above §5.4's minimum no pool starves; below it the open is refused (`t_pool_minimum`, `tests/buf_minimum.rs:47`) |

**The sweeps' oracle** (`faults.rs`) is Work 3's.
- **Before the fault.** Every op before the faulted one answers as on the clean run.
- **The faulted op** answers its own error's class and text: `Env(`, 58030; or `Corrupt(`, XX001.
- **A fault in an insert** (every insert read is a restart's load: `ColdPage`, `ColdMapLeaf` or A4's) must:
  - mark the store with that class;
  - make the next `seek_ge`, and every later insert and `get`, answer `Stopped(class)`;
  - and leave the write count unchanged from that op's end on.
- **A read fault in a `get`** must mark nothing. The rest of W then answers as on the clean run, and the walk, `check()` and `leak_check` pass at the end.
- **A write fault** is a dirty eviction, so it poisons in every op, a `get`'s included.

The fault seam is A-4a-B's `TreeFile`, unchanged. My own mutants O3 and O4 (section 7) show that the class checks, in both the faulted op and the `Stopped` answers, are load-bearing.

**`tree_model_prune`** (`btree_prune.rs`) is Work 4's.
- **The proptest.** 48 cases, seed `0x0A4A_0004`, persistence off; 1–400 ops over 24 user keys. The keys are eight 8-byte counters, eight with embedded zero bytes, and eight sharing a 200-byte prefix. The prefixed eight run to near `K_MAX`, so that their entry keys are `K_MAX − j`.
- **Each insert** passes the current `w`. `w` only rises, to at most the last ts.
- **After every op:**
  - the walk is a strictly ascending subset of the oracle, with values;
  - every version above `w` is found by `get`;
  - for every key and each distinct `S` of {`w`, the midpoint, the last ts, `u64::MAX − 1`}, `newest_at` equals the oracle.
- **Every 25 ops and at the end:** `check()` and `leak_check`.
- **Rows 6 and 7 and my O2** (the prune at `w + 1`) are caught.

**Limit 6.** Acceptance line 8's first grep is empty on all five files. Every test is a top-level `#[test]`, or `proptest!`'s. Every fallible helper returns `Result`, and the only cross-thread signal is `concurrent.rs`'s stop flag.

**Limit 7, run times.**
- **Bounded tests, quiet host.** On a fresh extract of the tip at load 5–7, each binary run alone and named:
  - `smoke`: 1.04 s;
  - `faults`: 4.75 s for its four tests, run in parallel;
  - `btree_prune`: 10.92 s;
  - `concurrent` (no bound): 10.91 s.

  All are within 30 s.
- **`big` (no bound).** 458.62 s in my single-threaded baseline at load 25–35. The implementer reports 85.77 s at low load.
- **The same baseline under load.** `tree_model_prune` took 45.92 s, so its margin depends on the host. At a normal load it is about a third of the bound.
- **A swap in the RESULT.** The worker gives smoke 10.76 s and concurrent 1.51 s, the reverse of these (NIT-7).

## 7. Mutation evidence

Each mutant ran on its own fresh `git archive 9afb6ce6 nucleus/v3 nucleus/v2 | tar -x -m` extract, with a copy of a pristine target (the runner's, with every workspace crate's artifacts and test binaries removed). Each ran only its named binaries, whole and with `--no-fail-fast`, at most 6 at once, under an outer 1500 s timeout. The definitions are in `~/.cache/nv3-review/gate-A-4a-D/tools/mutants.py`; the runner is `tools/run_mutant.sh`. Every extract was deleted, and the worktree's `git status` is clean.

| mutant | binaries | result | failing test, line |
|---|---|---|---|
| 1 INSERT-ERR-NO-POISON (`Op::run`'s error arm returns without `fail_stop`) | faults | caught | `fault_sweep_read_error` (faults.rs:598, "a failed read_at number 1, in op 133: after op 133 the store is Some(None) where the mark IoError was due"); also `fault_sweep_read_corrupt` |
| 2 RESTART-ERR-NO-POISON (an error of the restart's `ColdPage`/`ColdMapLeaf` pin or A4's `pin_mapleaf` returns without `fail_stop`; NoFrame untouched) | faults | caught | the same lines, read 1 in op 133 (an insert's restart load); also `fault_sweep_read_corrupt` |
| 3 READ-POISONS (`read_error` raises `Env`/`Corrupt` with `Context::Operation`) | faults | caught | `fault_sweep_read_error` (faults.rs:598, "a failed read_at number 10, in op 153: a get's read fault marked the store: after op 153 it is Some(Some(IoError))"); `fault_sweep_read_corrupt` (faults.rs:608, `DataCorrupted`) |
| 4 EVICT-WRITE-ERR-UNMARKED (E4's `write_at` error without `raise`) | faults | caught | `fault_sweep_write_error` (faults.rs:617, "a failed write_at number 22, in op 153: after op 153 the store is Some(None) where the mark IoError was due"; op 153 is a `get`) |
| 5 COUPLING-EARLY-RELEASE (W4's safety test `true`) | smoke, concurrent; big | caught | `smoke_insert_get_range_check` (smoke.rs:105, `Internal("T-COUPLING: a split reached a page with no retained parent (S-STORE §6.2)")`); also `concurrent_writers_and_readers` (writer 0: `Stopped(InternalError)`) and `big_insert_delete_scan` (big.rs:136, the same error) |
| 6 PRUNE-W-MAX (L3 marks with `u64::MAX`) | btree_prune | caught | `tree_model_prune`: "op 54: get of the version at ts 20 > w 19 answered None"; shrunk input head `Check, AdvanceW{6}, Tomb{21}, Put{3,34}, Tomb{13}, Check, Tomb{8}, Put{14,13}, Put{10,75}, AdvanceW{4}, …` |
| 7 TOMBSTONE-AS-VALUE (`decode_value` reads tag 1 as live) | btree_prune | caught | `tree_model_prune`: "op 2: newest_at of user key 21 at S 1: Some([1]) where the oracle has None" (the same case as row 6; it fails at `Check, AdvanceW{6}, Tomb{21}`) |
| 8 RESERVE-OVER (`alloc_lpids(plan.new_pages + 1, …)`) | faults | caught | `no_lpid_leak_small_values` (faults.rs:721, `leak_check`); also the three sweeps, whose card-W clean run fails `leak_check` first |
| A-0's UPSERT-REMOVE-FIRST, LOCATE-NO-RESET, DIRTY-LOST, RECYCLE-OFF | — | retired | they named the seed's upsert path and `pool`, deleted here |
| O1 READER-PARENT-EARLY-RELEASE (the card's suggestion: a reader drops its parent before latching the child) | concurrent ×5 | UNCAUGHT | 5 runs of 5 pass. On `btree_spec` it is caught by `reader_holds_its_parent_against_a_split` (btree_spec.rs:1670, "the reader holds P while it is about to latch B"). Not a gap (NIT-6). |
| O2 PRUNE-W-PLUS-ONE (L3 marks with `w + 1`) | btree_prune | caught | `tree_model_prune`: "op 72: get of the version at ts 35 > w 34 answered None" |
| O3 FAILSTOP-ALL-INTERNAL (`fail_stop`'s F1 makes every error XX000) | faults | caught | all three sweeps, e.g. "a failed write_at number 1, in op 116: op 116 answered … Internal(\"58030 inside a gated operation …\") where the fault's own error Env( was due" |
| O4 STOPPED-CLASS-LOST (`Poison::check` answers `Stopped(XX000)` whatever the mark) | faults | caught | all three sweeps, e.g. "op 134 after the mark answered Some(Stopped(InternalError)) where Stopped(IoError) was due" |
| O5 SEEK-BOUND-EXCLUSIVE (R4 re-descends from `bound ‖ 0x00`) | smoke, concurrent, btree_prune | UNCAUGHT | It can skip only an entry equal to a leaf's bound, so it needs a separator equal to an entry key. These runs never met one: a separator between two groups is a proper prefix of the right leaf's first key, which `bound ‖ 0x00` still precedes. On `btree_read` it is caught (`get_seek_on_built_trees`, btree_read.rs:174), as `read.rs` names it. Not a gap. |

**The card's suggestion (a)**, a `get` whose own frame acquisition fails a dirty eviction, is row 4 as it lands. An insert re-marks through `fail_stop`, so under row 4 the write faults before `N` = 22, all in inserts, still pass. It is caught at `N` = 22, a write in a `get` (op 153). The worker's own WRITE-SWEEP-GET-UNPOISONED, which edits the test to expect no mark, confirms that the sweep pins that classification.

**The systematic sweep (tier R).** This card adds no engine code. Its changed functions are test oracles, so the sweep is over the code they judge:
- Each of the eight new or ported tests is load-bearing for at least one mutant above:
  - smoke: row 5;
  - concurrent: row 5;
  - big: row 5 (big.rs:136);
  - the three sweeps: rows 1–4, O3, O4;
  - the leak test: row 8;
  - `tree_model_prune`: rows 6 and 7 and O2.
- The sweeps' clauses each bite on a distinct mutant: the faulted op's class and text (O3), the mark (rows 1, 2 and 4), `Stopped(class)` (O4) and a `get`'s no-mark (row 3). The "nothing more is written" clause has none (NIT-4).
- The rest of the sweep is A-4a-C-F2/F3's open survivors, re-run on this card's tests (section 8).

## 8. A-4a-C-F2 and F3: what this port changes

I re-ran the 18 open A-4a-C mutants against this card's four fast binaries (faults, smoke, concurrent, btree_prune), with the A-4a-C gates' own edit text, verbatim:
- F2 (b): G04, G27, G47, G61;
- F2 (c): G02;
- F2 (d): G29;
- F2 (e): G28;
- F3 (b): G12–G16, G18, G19, G44;
- F3 (c): G59, G60;
- F3 (d): G01.

| mutant | A-4a-C item | result on faults, smoke, concurrent, btree_prune |
|---|---|---|
| G04 NOFRAME-WAITS-UNDER-LATCH | F2 (b) | UNCAUGHT |
| G27 L6-EXTRA-KEPT | F2 (b) | UNCAUGHT |
| G47 L6-RESTART-ON-NONE-ONLY | F2 (b) | UNCAUGHT |
| G61 NOFRAME-RESERVES-ONE | F2 (b) | UNCAUGHT |
| G02 KEEP-UNNEEDED-DIRTY-PIN | F2 (c) | UNCAUGHT |
| G29 EXISTS-ACCEPTED | F2 (d) | UNCAUGHT |
| G28 A2-KEEPS-ALL-HELD | F2 (e) | UNCAUGHT |
| G12 LEAF-POINT-BALANCED-LE | F3 (b) | UNCAUGHT |
| G13 GROUP-NEAREST-LE | F3 (b) | UNCAUGHT |
| G14 WINDOW-LO-OPEN | F3 (b) | UNCAUGHT |
| G15 WINDOW-HI-OPEN | F3 (b) | UNCAUGHT |
| G16 WINDOW-ROOM-LEFT-OFF | F3 (b) | UNCAUGHT |
| G18 THIRD-LO-FLOOR | F3 (b) | UNCAUGHT |
| G19 THIRD-HI-CEIL | F3 (b) | UNCAUGHT |
| G44 PLAN-MARKS-IGNORED | F3 (b) | **caught**: `tree_model_prune`, "insert of user key 8 at ts 22 with w 19: Err(\"Internal(\\\"plan/apply drift: the leaf root's separator differs from the plan's (the execution refused what the plan accepted on a copy)\\\")\")" |
| G59 TAKEN-NOT-ADVANCED | F3 (c) | UNCAUGHT |
| G60 CASCADE-PROPAGATES-LEAF-SEP | F3 (c) | UNCAUGHT |
| G01 RAW-FREE-ABSORB | F3 (d) | UNCAUGHT |

**What this changes.**
- **A-4a-C-F3 (b) narrows by one.** `tree_model_prune` kills G44. It is the first test whose splits run with a non-empty prune (a rising `w` over versioned keys). With G44, the plan's ignored marks drift from the execution's, which refuses with XX000.
- **The other 17 stay open for A-4a-E, as recorded.** Each survives all four binaries. `big` was not run for them: its oracle is smoke's at scale.
- **F2's damage branches.** The sweeps (rows 1–3) drive device faults through the writer's restart loads (`ColdPage`, `ColdMapLeaf`, A4's `pin_mapleaf`), a damage path that F2 (d) does not list. G29 (`Exists` at a creation) still needs its own test.
- **Retiring `model.rs` and `check.rs` removes no `btree` coverage.** Both ran on the seed tree.

## 9. Host smoke

The card has no `## Host smoke` section, so there is nothing to run. Nothing in the diff calls `systemd-run` or reaches a bus socket.

## 10. NITs

- NIT-1 (take it with RW-1): with line 8 fixed, Work 1's braced `pub use btree::{BTree, Inserted, TreeStats};` passes. The three-line form can go back to it. The provenance comment's last two sentences then go too: they describe the old line 8, which no longer greps `btree::{`.
- NIT-2: RESULT item 7 quotes `buf/mod.rs`'s and `PageId`'s blocks, but points at `git diff` for `lib.rs`'s instead of quoting them old and new.
- NIT-3: the `PoolStarved` doc edit in `store.rs` is outside Limit 2's list. It only deletes a clause about the retired `pool` that is now false, which I accept.
- NIT-4: in the sweeps, the write count is compared from the faulted op's end on, and the `seek_ge` made after the mark falls inside that op's span. A write made between the fault and the op's end, or by that `seek_ge`, would go unseen. On this build, E4's check of the mark immediately before `write_at` (§9.2 item 5) closes that window. A `TreeFile` counter of writes after the armed fault fired would pin it directly.
- NIT-5: a fault landing in W's last op (an insert) has no later insert or `get` to answer `Stopped`. Only the `seek_ge` is checked there. Other values of `N` cover both.
- NIT-6: the concurrent readers' oracle (ascending, decodable, self-consistent values) cannot see a skipped entry. It is the seed's oracle and the card's pin. My O1 shows it: READER-PARENT-EARLY-RELEASE survives 5 runs of `concurrent_writers_and_readers`, while `btree_spec`'s `reader_holds_its_parent_against_a_split` kills it deterministically, so the build has the coverage. A schedule-independent strengthening exists if a later card wants one: with `w = 0` nothing leaves the tree, so a user key a reader has seen must appear in every later window of that reader that covers it.
- NIT-7: RESULT item 4 gives smoke 10.76 s and concurrent 1.51 s. Run by name, they are 1.04 s and 10.91 s (section 6). With `-q`, cargo prints the two binaries unnamed and in alphabetical order, concurrent first, so they were probably read in the wrong order.

## Follow-ups

**A-4a-D-F1** (doc only; for the next card that edits these files, or a doc card; P or S). Stale references to the retired seed sit in files this card's Touch only or Limits kept out of reach. Each is now false:
- `src/btree/mod.rs:5–7`: "The seed's `tree` and `pool` stay until card A-4a-D retires them and re-exports this module's handle at the crate root."
- `src/lib.rs:30`, in the `buf` (card A-3a) bullet: "No tree uses it yet." Limit 3 confines `lib.rs` to Work 1's edits, and Work 1 does not list this sentence, although it rewrites `buf/mod.rs`'s twin of it.
- `src/page.rs:109–111` and `:564–565`: the seed's pages written with `id`, `epoch` and `crc` 0 and never sealed, citing `lib.rs`'s "Seed status" clause, which this card deleted.
- `Cargo.toml:43–54`: the self dev-dependency's comment says it exists "so `tests/model.rs` sees `insert_early_release`", and discusses a `[[test]] model`. Both are gone. The hook's user is now `tests/btree_model.rs:565`.
