Card: A-7a
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 Code review sub-agent (Opus 5.5, effort max) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch, and is not the orchestrator
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: f89be6498e55ad9e2cc028d228edbf8a82d8b71e
Mutants: each row on its own fresh `git archive f89be649 nucleus/v3 nucleus/v2 | tar -x -m` extract, exact count-asserted edits on files hashed against the tip's blobs, a copied pristine target with nucleus-store cleaned, only the named binaries, at most 2 extracts at once; a scenario kill is a census through `harness::kill_evidence` over the test's own bounds (PCT depth 3, 1,000 executions, 100,000 steps, its own seed; first failure replayed), on the pinned checker (shuttle-engine 0.1.10, shuttle-std 0.1.7) | §15.1: EXHAUST-DOUBLE-EVICT -> two_exhausters form (i) 1000/1000 V, first #0 replayed ("B's first touch answered Internal(... kind Leaf and id 0x6 ...)"); form (ii) 0/1000 (not its judge) | EXHAUST-BLOCKING-CLAIM -> form (ii) 1000/1000 V ("Seen(LatchQueued, Lpid(0), FrameId(41)), not Done(B)"); form (i) 0/1000 | CLAIM-LATCHES-MAP -> cross 1000/1000 D | RESERVE-PER-THREAD-ONLY (sizing.rs r_epoch_min = threads) -> floor 1000/1000 S at W3 | CLAIM-DEPTH-TWO -> floor 1000/1000 V at :1207 ("Some(2), not 1"), and separately form (i), form (ii), cross 1000/1000 V each (held_one 2) | card: WRITE-GUARD-SKIP-MAP -> touch_check_table (b), taken_rules (1) | WRITE-GUARD-SKIP-TREE -> insert_after_flip_copies_the_leaf | COPY-SKIPPED -> wg_first_touch_copies_and_marks (b), wg_claim_error_marks_under_latch, insert_after_flip, touch_check_table, taken_rules, and the four scenarios 1000/1000 V each | COPY-ALWAYS -> wg_first_touch (a), insert_into_a_clean_leaf, copy_predicate_table | COPY-SECOND -> wg_first_touch (c) | WG-COPY-KEY-WRONG -> wg_first_touch (b), insert_after_flip, cross 1000/1000 V | WG-COPY-EPOCH-WRONG -> wg_first_touch (b), insert_after_flip, forms (i), (ii), cross 1000/1000 V each | WG-NO-MARK -> wg_first_touch (a), mutation_takes_current_epoch, write_guard_tree (2 of 2), touch_check_table, forms (i), (ii) 1000/1000 V each | CLAIM-ENV-UNRAISED -> wg_claim_error_marks_under_latch | re-judged: TAKEN-NEVER -> taken_rules (2); TOUCH-CHECK-DIRTY-ONLY -> taken_rules (1), touch_check_table (a); COPY-PREDICATE-CLEAN-LPID -> copy_predicate_table; MUTATE-OLD-EPOCH -> mutation_takes_current_epoch | sweep: S2 dirty test negated, S4 MapLeaf e-1 test negated, S5 mark before copy (ce read first), S6 mark before copy (ce read after), S7 copy_from_slice dropped (form (i) 1000/1000 V too), S8 key arms swapped, S9 and S9b each guard method -> mark_dirty, S10 a waiting draw in place of reserve_acquire (form (i) and floor 1000/1000 S; the claim test hangs), S11 W3 latches the page's MapLeaf (forms (i), (ii) 1000/1000 D): each caught; S3 MapLeaf copied at any ce < e -> ck_map 2 failed, ck_step2 1 failed; S1 ce > e not refused, S14 the decision's error ignored, S12 install's error ignored, S13 W4's error ignored -> UNCAUGHT (A-7a-F2); gate's own: OWN1 COPY-AFTER-ENTRY (set_entry_locked calls write_guard after set_map_ref) -> UNCAUGHT by touch_check_table, taken_rules, wb_unit, ck_map, ck_step2, ck_unit, ck_order whole; a gate probe shows it puts page 1's epoch-2 byte in image 1 (A-7a-F1) | OWN2 WG-FIRST-PAGE-ONLY (mutate copies only an operation's first page) -> UNCAUGHT by write_guard_tree, btree_split, btree_spec, btree_floor, btree_harness whole; a gate probe shows image 1 loses a page (A-7a-F1) | controls: the four censuses on the correct build each "no execution failed"; both probes pass on the correct build
Followups: A-7a-F1, A-7a-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `f89be6498e55ad9e2cc028d228edbf8a82d8b71e`.

- `Pool::write_guard` is §5.6 "When it copies", "After the call" and "Reserve", sentence by sentence, and every store path that changes a page's content goes through it or is a page §5.6 exempts. Concurrency, latch order and the error paths hold.
- Every mutant the card names fails: the 14 rows and the 4 re-judged. Each scenario kill fails in 1,000 of 1,000 executions, its first failure replayed. Form (ii) was judged on its own (a census of its own seed), not behind form (i).
- **No DEFECT.** The worker's tests pin everything the card asks.
- **Two follow-ups, test gaps the sweep and the gate's own mutants found.** The code is right on both, but no test would notice if it broke:
  - A-7a-F1, data-loss class. Two of the gate's own mutants lose image-`k` content and pass every test. One makes the map-site copy after the entry changes; the other copies only the first page of an operation. Gate probes show both losses.
  - A-7a-F2. `write_guard`'s error answers are unpinned.

## 1. Gate run (GATE-PROMPT step 1)

- The scaffold's `fresh-gate.sh` and `git-env.sh` came out through the shallow `--no-local` clone with hooks off. The printed scaffold id was `3a77ef621e5237e877ba625c93ce0a8aa2026f85`, with no `EXTRACT FAILED`.
- The run used `systemd-run --user --scope --quiet -p CPUWeight=10000`, `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-7a` and `CARGO_BUILD_JOBS=4`, from `~/Workspace/neutron-v3`, on the full id. It ran from 14:45:20 to 15:03:31.
- `fresh-gate:` lines:
  - `fresh-gate: commit f89be6498e55ad9e2cc028d228edbf8a82d8b71e`
  - `fresh-gate: base 3a77ef621e5237e877ba625c93ce0a8aa2026f85`
  - `fresh-gate: checks passed (5193 files hashed in 1.56 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
- Steps:
  - test, clippy, fmt, deny, wasm32: 0.
  - relbuild: 0 ("nucleus-sql built in release at opt-level 3 under ulimit -v 10485760").
  - core-paths-selftest: 0; enforcement-tests SKIPPED (no scripts/ or tools/ change); api-surface-selftest and api-surface: 0.
- Literal last line: `GATE EXIT=0`. No known load row and no flake.
- The worktree was at the expected tip, clean, five commits on `3a77ef62`. Nothing was built or edited in it.

## 2. Scope and Acceptance

- The diff touches the 13 Touch paths only.
- Acceptance lines 7–10 were run on a fresh `--no-local` clone at the tip and printed their success lines. On the Base, line 10's pattern finds 13 lines and line 8's finds 5, so neither is vacuous.
- Lines 1–6 are the fresh gate's (`ck_reserve` 5 passed, `write_guard_tree` 2 passed, wasm32 built).
- `src/lib.rs` and `src/buf/mod.rs` change `//!` lines only; `wb_support` changes comment lines only.
- `src/` gains no `unsafe`, `unwrap`/`expect`/`panic`, `allow`, TODO or truncating `as`. Every new pub item is documented with its §.

## 3. Correctness (depth R: every changed function)

- **`needs_copy`** is Base's `needs_epoch_copy` table, unchanged, with `e` given:
  - `ce == e` → no copy;
  - `ce > e` → `Internal` through `raise_own` (XX000; the card's SF-3 choice);
  - an LPID page → its dirtiness;
  - a MapLeaf → `e − 1 == ce` and not `taken`, the take read under the page's latch.
  - `needs_epoch_copy` is its two-line wrapper, so S3 and `write_guard` cannot drift apart.
- **`write_guard`**:
  - W2, then W3 only on a `true` answer. W3 takes the key by `page_of`'s inverse and reads `ce` under `g`. It runs `reserve_acquire` (draw, then claim, neither blocking), `copy_from_slice(g)`, then `install(key, ce)` under the caller's latch. `install` releases the reserve latch before it answers, so the claim depth is 1.
  - W4 is `g.mark_dirty(e)`.
  - There is no map latch, no nested `write_guard`, and no mark check at entry (Q1: the acquisitions, DR1, K1 and K8's re-check cover it).
- **No mutation that a checkpoint still needs can skip the copy.** Every path under `src/` that changes a page's bytes:
  - `btree::mutate`, and so `write_guard`, precedes every change of a held page at all five call sites. The leaf split at `:681` and the leaf root's rewrite at `:781` change the leaf `:657` mutated. The new pages are `CreatedPage`s at `e` (§4.1 `:241`).
  - `set_entry_locked` reaches `write_guard` from E5, from D1's adoption, and from `Pool::set_entry`, before `set_map_ref`.
  - The MapInner sites (`set_mapleaf_ref`, `grow_map`, `set_image_ref`) copy nothing, by §5.6.
  - E3's seal, D1's seal and K8's seal rewrite the header of the content being written. They do not mutate it.
  - The map phase writes only its own buffers (`step2.rs:865`, `:989`).
  - No tree free exists yet (Work 0 (5) confirmed). The page half of the free is A-4b's F1.
- **Concurrency.**
  - `write_guard` always runs under the page's exclusive latch and a gate hold, so no flip, eviction or other writer changes `ce`, the dirty flag or the take between W2 and W4.
  - E5 (victim latch, then MapLeaf latch) and D1 (page latch, then MapLeaf latch) now reach the reserve. R-1-memory §4.3 item 3 allows this: one reserve frame per thread, tried and never waited on.
  - A thread that holds a reserve latch waits on no page or map latch:
    - a claim's register entry;
    - step 2's D2;
    - the map phase's drain;
    - M4 (i), which releases its reserve frame before it blocks on a MapLeaf's latch in (ii).
  - So a spin in `reserve_acquire` under a page latch ends within the bound.
  - S10 (a waiting draw) and S11 (W3 latches a MapLeaf) each fail in every execution, which shows the scenarios see both hazards.
- **Error paths.**
  - Every W2, W3 and W4 error is raised while the caller still holds `g`, so the mark comes before the page's latch is released (§9.2 item 1). `wg_claim_error_marks_under_latch` pins the claim's 58030, and S5 and S6 fail it.
  - A W4 error after a successful W3 leaves an installed copy, but in a marked store, and the doc's "a page whose copy step failed is left as it was" is about W3. On a pool built with `Pool::new` (no reserve), `write_guard` on a page dirty before a flip now raises `Invalid`. No store code flips such a pool, and every btree test pool is write-back.
- **`touch_check`'s deletion.** It had one caller. No test asserts its refusal except the two re-pinned. The full suite passes unedited elsewhere, every `btree_*` test included.
- **The re-pins follow the spec, not just green.** In `touch_check_table` (a)/(b) and `taken_rules` (1) the refusal is replaced by what §5.6's MapLeaf sentence makes the same call do:
  - the eviction goes on and the store is unmarked;
  - the MapLeaf's copy is `Copy {.., content_epoch: 1}`;
  - the MapLeaf is dirty at 2;
  - `needs` answers `false`;
  - the entry names the new home and reads back.
  - Cases (a′) and (c) keep every assertion and gain one, and case (1)'s `needs` assertion stands. What they do not pin, the copy's content in the image, is A-7a-F1.

## 4. The scenarios, and PLAN §10 item 19 point (2)

- Every `wg_first_touch` stands where `first_touch` stood. The setups are S3 still. Seeds, bounds, pauses and assertions are unchanged.
- `wg_first_touch` differs from `first_touch` only in calling store code and in reading `e` once.
- On the pinned checker, all four pass on the correct build. All five §15.1 mutants fail as the card states (the Mutants line), each in 1,000 of 1,000 executions with the first failure replayed.
- **Point (2): properly judged here.**
  - The last form is S-STORE text, which wins over the plan: §15 "Stand-ins" names `t_epoch_reserve_two_exhausters` at A-7a as a test whose stand-in form is its last form, and §15.1 row `:1559` states it.
  - Its pass conditions read image `k` through S2 (`image_as_oracle`, `check_image` through the file), the last touch's completion and the reserve's latch hook.
  - The five mutants are reserve and claim mutants, none in §13 step 0's item 2, which S1 leaves out.
  - The setups' S3 first touches are fixture: the same code as W2–W4. Under each of the five mutants they fill the reserve identically, so they mask no kill (NIT-3). The floor's `install_held` cannot be a `write_guard` call.
  - The owner's confirmation stays the owner's (Q15). Nothing here depends on it.
- **"Form (ii)'s kill behind form (i)'s" leaves no mutant unjudged.**
  - The only mutant judged by form (ii) alone, EXHAUST-BLOCKING-CLAIM, passes form (i), so the `#[test]` reaches form (ii).
  - The gate's separate censuses show the other claims too: CLAIM-DEPTH-TWO, WG-COPY-EPOCH-WRONG and WG-NO-MARK each fail form (ii) 1000/1000.
  - One correction to the card's text: under WG-NO-MARK the scenarios fail at the checkpoint's refused second copy of MapLeaf 1, not at the image's markers (NIT-2).

## 5. The worker's anomalies, ruled

1. **The read-only `packed-refs.lock`.**
   - The worktree's common dir is `~/Workspace/neutron/.git`, whose `packed-refs` is mounted read-only in the sandbox. The message is git 2.47's after-commit ref packing failing to take its lock.
   - Each commit landed as a loose ref: `refs/heads/card/v3-A-7a` = `f89be649`, not in `packed-refs` (unchanged since Nov 29), and connectivity checks clean.
   - Benign.
2. **The 4-second wasm32 build into an empty directory.**
   - Reproduced alone into a fresh empty `CARGO_TARGET_DIR`: 3.17 s, rc 0, `libnucleus_store.rlib` produced.
   - Its only dependencies are nucleus-env and thiserror's proc-macro chain, and it is a lib build on 16 cores. Genuine.
3. **The run-to-run variation (cross 34.76–36.17 s).**
   - Measured alone, at the Base and at the tip, each on its own extract:

     | ck_reserve | Base | Tip |
     |---|---|---|
     | whole file, one thread | 139.76 s | 139.48 s |
     | whole file, default threads | 77.29 s | 74.75 s |
     | two_exhausters | 68.14 s | 68.06 s |
     | cross | 34.77 s | 34.87 s |
     | floor | 36.13 s | 35.97 s |

   - The variation is wall-clock noise of a few percent. Limit 10 holds, and `write_guard_tree` takes 0.02 s.

## 6. A-4b and A-6c on this merge

- **A-4b can launch as it stands, cut from the tip that contains this merge.**
  - Work 0 (2) finds `HeldPage::write_guard` and `mutate` calling `page.write_guard(e)`.
  - Its Work 9 Old blocks (a), (b), (c) each occur exactly once in this `lib.rs` (now `:91`, `:108-109`, `:76-77`).
  - Its line references move by a few lines, and its Work 0 rebinds them.
  - `HeldPage::mark_freed` goes beside this card's `HeldPage::write_guard`, and its 3-code-line count in `frame.rs` is unaffected.
  - Its F1 (`mutate` before `mark_freed`) is exactly R18. Its `free_after_flip_copies_the_page` will judge the page half that A-7a-F1 notes is unpinned on the tree's multi-page path.
- **A-6c (draft) needs one edit before it launches.**
  - Work 7's quoted clause "the checkpoint (§13): A-7a, A-7b, A-7c" now reads "the checkpoint (§13): A-7b, A-7c" (`lib.rs:116`). Its New should carry that text, and its conditional sentence can go.
  - Its Read references `src/lib.rs:105` and `:113-117`, which are now `:106` and `:114-118`.
  - Nothing else of A-6c's touches this card's lines.

## 7. Findings

- **A-7a-F1 (test gap, data-loss class).** The gate's own mutants OWN1 and OWN2 survive every test of the crate's map, step-2, unit and tree binaries.
  - Gate probes, appended to a fresh extract and passing on the correct build, show what each breaks:
    - **OWN1**, the map-site copy made after `set_map_ref`: the eviction of a page touched in epoch 2 under an untaken MapLeaf puts page 1's epoch-2 byte (`0xC1`) into image 1.
    - **OWN2**, `mutate` copying only an operation's first page: image 1 of a tree split after a flip has 5 pages where its twin has 6.
  - The tests pin that the copy exists, but not its content through the image at the map site. They also pin only single-page tree mutations.
- **A-7a-F2 (test gap, error answers).** S12 (install's refusal ignored), S13 (W4's refusal ignored) and S1/S14 (the `ce > e` refusal dropped or ignored) survive.
  - Each error is still raised, so the store is marked and every later acquisition and write is refused. No durable state changes.
  - But `write_guard` answers `Ok` to its caller, which then mutates the page. No test calls `write_guard` where W4 or `install` refuses. `ce > e` was unpinned before this card, in `needs_epoch_copy`.
- **NIT-1.** `write_guard`'s doc says "A page whose copy step failed is left as it was". A W4 error after W3 leaves an installed copy, in a marked store. It could say so.
- **NIT-2.** The card's WG-NO-MARK row says forms (i)/(ii) fail at the image's markers. They fail earlier: "an install of a second epoch copy of Map { level: 0, index: 1 }", at the checkpoint's second adoption.
- **NIT-3.** §15.1 row `:1559` lists S1, S2 for the last form. Its setups still make S3 first touches, as fixture: identical code that masks none of the five mutants. This goes to the spec batch with SF-2: the row could say that the setups' copies are made by S3.
- **Spec batch.** SF-1 to SF-4 as the card states them, plus NIT-3.

## Follow-ups

- **A-7a-F1 (tests only; nucleus-store tests).**
  - Pin `write_guard`'s copy content through the image at both store sites:
    - (a) In `tests/wb_unit.rs` or `tests/ck_reserve.rs`: a page touched in epoch `e` under a MapLeaf at `e − 1` that the map phase has not taken, no pre-touch. Evict it. Then S1's checkpoint and S2's image check: image `e − 1` reads the page's epoch-`(e − 1)` content.
    - (b) In `tests/write_guard_tree.rs`: a tree with an inner root, every page dirty at `e − 1`. After a flip, inserts that split a leaf, so one operation mutates the leaf and its parent. Image `e − 1` through `s2_tree_pages` equals the image of a twin store that made no insert after the flip.
  - Mutants: COPY-AFTER-ENTRY (`set_entry_locked` calls `write_guard` after `set_map_ref`) and WG-FIRST-PAGE-ONLY (`mutate` copies only an operation's first mutated page). Each must fail its test.
  - The gate's probe code is in `~/.cache/nv3-review/gate-A-7a/tools/mut.py`, rows `P-*`.
- **A-7a-F2 (tests only; nucleus-store tests).** Pin `write_guard`'s error answers:
  - On a freed LPID page (S3's free), `write_guard` answers `Invalid` and marks. Mutant: W4's error ignored.
  - Where `install` refuses a second copy of a key (two flips with no step 2 between, if S1 allows it; otherwise the case is recorded as unreachable until A-7c), `write_guard` answers `Internal`. Mutant: install's error ignored.
  - The `ce > e` refusal, if a fault seam can make a frame's content epoch run ahead, else recorded as untestable without one.
  - The caller must see the error, not only the mark.

Evidence: `~/.cache/nv3-review/gate-A-7a/`:
- `gate.stdout` and `gate.stderr`, the fresh gate's output;
- `07-summary.txt`, and `mut/` holding each row's diff, build log, run log and json;
- `06-acceptance-7-10.txt`, `09-wasm32-probe.txt` and `10-timing.txt`;
- `tools/`, the scripts.
