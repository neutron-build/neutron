Card: A-3c-C-C
Class: impl
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 22668094-d61a-4f0b-8b9f-ba1320fb6a1a (T3 Code review sub-agent, the P gate for A-3c-C-C, tier R, effort max with the systematic sweep; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, its amendments r2, r2b and F4, the GLM 5.4 runner attempts, nor any earlier verdict, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 89f3702fc0a9160d6a31ec7c456d6528571987a6
Mutants: the card's 21 rows as 27 forms, each on a fresh `git archive | tar -x -m` extract with nucleus/v2 beside it and a copied pristine target with nucleus-store's artifacts deleted, named binary only: TAKEN-NEVER (a, b) -> taken_rules; TOUCH-CHECK-DIRTY-ONLY -> taken_rules; TAKEN-BEFORE-READ (a, the take at the choice) -> taken_after_read 2/2, (b, the take after MapSourceSlot) -> recheck_order (taken_after_read passes, NIT-4); SLOT-NO-RECHECK -> taken_after_read 2/2; EPOCH-K-HOME-CURRENT -> map_dirty_mapleaf_home; S4-MAPLEAF-NEVER -> mapleaf_home_freed; S4-MAPLEAF-IGNORES-LIST -> listed_home_kept; IMAGE-REF-UNSET -> image_refs_set; ROOT-IMAGE-NOT-MOVED -> root_image_moves; INNER-FROM-CURRENT -> map_inner_from_image_refs; MAP-ABANDON-UNCHECKED -> map_refuses_after_abandon; MAP-LIST-SLOT-NOT-FREED -> map_frees_rewritten_list_slot; MAP-HOME-SLOT-FREED -> map_frees_rewritten_list_slot; E2-TAKEN-RECORDED -> taken_rules; GROW-NO-MOVE -> root_image_moves; RECHECK-IGNORES-RECORD (a, b) -> recheck_sees_record 2/2; PENDING-HOME-FREED -> pending_home_kept 2/2; M5-FREES-ONE-RECORD (a, b) -> map_frees_rewritten_list_slot; RECORD-AFTER-TAKE-ACCEPTED -> record_after_take_refused; RECHECK-RECORD-FIRST (a, b) -> recheck_order 2/2; NULL-BASE-UNCHECKED -> null_base_rechecked 2/2; F4-LIVELOCK (Work 10b) -> flip_pending_needs_own_pass 12/12, never a hang | gate's own: G1 P-DRAIN probe on the unmodified tip -> DEFECT (RW-1); G2 SS07 (frame take after its latch) -> UNCAUGHT, contention only (F3); G3 SE01 (E6's listed read before I's latch) -> UNCAUGHT, contention only (F3); G4 A-3c-C-B's SR08 on the converted data_phase_unlinks_middle_copy -> UNCAUGHT at the tip, caught at the base (RW-2); SR23 -> caught at both | systematic sweep, 102 forms: 46 caught, 3 caught only by a hang (F2), 24 equivalent, 5 report hooks, 7 contention only (F3), 17 findings (3 RW-1, 14 F1)
Followups: A-3c-C-C-F1, A-3c-C-C-F2, A-3c-C-C-F3

## Verdict in brief

**REWORK** on `89f3702fc0a9160d6a31ec7c456d6528571987a6` (base `c4bc6013`; the scaffold is now `cb65960e`, and a trial merge is clean).

- **The fresh gate passes:** `GATE EXIT=0`, 89 `test result:` lines, all `ok`.
- **The map phase is sound except for its drain (M0).** M1–M6, the image refs, the `taken` rule, the touch check by §5.6, E2′'s `taken` case, E6's `MapLeafRefSetting` and S4's MapLeaf clause match Work 1–6 and S-STORE 7.27 §13 step 2 sentence by sentence. The suite kills every card mutant row, all 27 forms. One reading of row 3 escapes its named test (NIT-4).
- **RW-1 (blocking): the drain.** The drain stops at the register's first empty entry, so `step2_map` can return an image holding a page's pre-flip content (deterministic, 3 runs of 3). With that fixed, the card's own M0 order still refuses an in-flight previous-epoch LPID write with XX000 (3 of 3). §13 step 2 forbids both. The card text needs an amendment first (section 3).
- **RW-2 (blocking): a lost kill.** Work 8's conversion of `data_phase_unlinks_middle_copy` loses A-3c-C-B's SR08 kill: caught at the base, it survives at the tip.
- **Work 10b (A-3c-C-B-F4) is delivered** (section 8).
- **A-3c-C-D's variants 14–19 are all placeable** as written on this code and its hooks (section 9).
- **The systematic sweep adds three follow-ups:** F1, the deterministic test gaps, which the rework should take; F2, livelock mutants that hang `ck_map` instead of failing it; F3, contention-only orders.

## 1. The gate run

- **The extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id is `cb65960e0a7b06d4f6784642a99bd2e79df3191a`. Neither file failed to extract, and `$fg` was removed afterwards.
- **The command.** It ran on the full tip id under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-C`, from 12:15:39 to 12:42:43. The gate's mutant builds ran beside it.
- **The output.** stdout, except for the test lines; stderr was empty:
```
fresh-gate: commit 89f3702fc0a9160d6a31ec7c456d6528571987a6
fresh-gate: base cb65960e0a7b06d4f6784642a99bd2e79df3191a
fresh-gate: checks passed (5112 files hashed in 6.95 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
advisories ok, bans ok, licenses ok, sources ok
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
api-surface: no files in scope
STEP api-surface EXIT=0
GATE EXIT=0
```
- **The result.** There were 89 `test result:` lines, all `ok`. No FAST-TRACK §3 load row appeared, and nothing was re-run.
- **Host smoke.** The card has no `## Host smoke` section.
- **Rule 8.** No added line names `systemd`, a bus socket or `/run/user`, or starts a process.
- **Stability.** The whole `ck_map` binary, built from a fresh extract of the tip, passed 400 runs of 400, 8 at a time, at a 1-minute load of 37 to 69.

## 2. Scope, the trial merge and Work 0

- **Scope.** `git diff nucleus/v3-scaffold...89f3702f --stat` lists 16 files, all inside Touch only:
  - `src/buf/{cmap,evict,imagelist,mod,pool,slots,step2,wb}.rs`;
  - `src/lib.rs`, with `//!` lines only;
  - `tests/{ck_map,ck_unit,fs_race,wb_slots,wb_unit}.rs`;
  - `tests/wb_support/{ckpt,oracle}.rs`.
  No protected path is touched. The gate re-ran Acceptance lines 5 and 6, and both pass. No added `src` line has `unwrap`, `expect`, `panic!` or `debug_assert`. No added line carries debug output or mutant residue.
- **The trial merge.** `git merge-tree --write-tree nucleus/v3-scaffold card/v3-A-3c-C-C` is clean (tree `6a334112…`). The scaffold's delta since the base, `c4bc6013..cb65960e`, is C-2a in `crates/nucleus-sql` plus `verdicts/C-2a.md`. It shares no file with this card.
- **Work 0 (a).** SF-C8 and SF-C9 are settled: S-STORE 7.26 (S-OMICRON, merged at pass 204) carries both, with R-1, R-2, the re-check's order, the null base's re-check, S-OMICRON-F1 and the refusal from the take on.
- **Work 0 (b), the worker's ESCALATE 1.** The base carries S-STORE 7.27 (S-PI, `d7dbb092`), where the card names 7.26. The gate accepts 7.27, because:
  - the 7.26→7.27 diff leaves §4.1, §4.4, §5.6, §13 and §15's S1–S3 byte-identical;
  - its I-CKPT-AT-T row change is exactly amendment r2b's rulings E1 and E2: the record variant's first hold comes after the copy look and before the frame look, and the pending-home run is held after the victim's latch is released.
  The card's "7.26" is stale text (NIT-1). No STOP was owed.
- **Work 0 (c).** K1–K8 are bound in the RESULT at the base's lines. The gate checked K1–K5 against `c4bc6013`: `cmap.rs:94`, `:326`, `:432`, `:545`, `:678`, `:873` and `:991`, `slots.rs:373`, and E6 at `evict.rs:369`.
- **The worker's other ESCALATEs and anomalies.**
  - ESCALATE 2 is NIT-4.
  - ESCALATE 3 (three card predictions were wrong, and the tests were strengthened) is accepted. Each change strengthens a test:
    - `home_intact`, because a freed home is reused at once;
    - a two-releasable-record case;
    - image 1 is built before 9.11's abandonment.
  - ESCALATE 4 is answered: row 14 as the card words it ("Work 4's case removed") is caught by `taken_rules`.
  - The `.probe` file the worker reported is not in `refs/heads/card/`, where the refs are packed. The worktree holds only the runner's ignored inputs.

## 3. RW-1: the drain (M0) — required

The gate's probe is at `~/.cache/nv3-review/gate-A-3c-C-C/tools/probe_drain.rs`. It runs on a fresh extract of the tip.

**(a) The loop ends at the register's first empty entry.**
- M0 walks the register's copy with `while let Some(f) = register.get(at).copied().flatten()`.
- `begin_map_phase` copies the register as it stands. A write that leaves it empties its entry in place (`State::leave`), and a registration takes the first empty entry.
- So when two writes are in flight together and the earlier-registered one ends first, the copy reads `[None, Some(f_B), ..]`, and the drain waits on nothing.
- **P1.** Two probe registrations, then the first left. `MapDrainWait` fires 0 times, where it should fire once.
- **P2.** `ckpt_fixture(31, [2, 6], [], false)`, then `s3_touch_leaves(&[0, 1])`. A and B are the §5.2 previous-epoch evictions of pages 2 and 6, both after the flip, both held at `VictimWritten`. A is released and ends; then `s1_checkpoint` runs as C.
  - C never waits for B. It returns `Ok(ImageMapRoot { image: 1, level: 2, .. })`.
  - S2 reads image 1 with page 6's marker `0x16`, its pre-flip home, where the oracle says `0x86`. D1 passed page 6's frame over because B's write was in flight.
  - When B is released, its append is refused ("open for no image": `Internal`, XX000), and only then is the store poisoned.
  - 3 runs of 3.
- Once A-7c's steps 3–4 exist, a meta written before B's append would make that image durable, with page 6's last epoch-`k` write lost after a crash.

**(b) The card's M0 order refuses the write the drain waits for.**
- With only the loop fixed (variant FIX-LOOP), C waits on B's frame (`Seen(MapDrainWait, FrameId(24))`). B's append is then refused with "a record for LPID 6 appended to the image-record list after the map phase began" (`Internal`, XX000), and the store is poisoned. 3 runs of 3.
- The cause is that `begin_map_phase` sets `map_started` before the drain, and Work 2's refusal rejects every LPID append once `map_started` is set.
- S-STORE 7.27 §13 step 2 says the opposite: "then the **map phase**, once the data phase has ended and no write of epoch-`k` content is in flight, whether a claim (§5.6), a §5.2 previous-epoch victim or a data-phase write: it waits on each such write's latched frame, holding no latch, so the list is complete when it starts, and an append for a page other than a map page after it has started is an engine invariant violation". Elsewhere the spec says "it starts only once no write of epoch-`k` content is in flight, a §5.2 previous-epoch victim's included (C3)".
- The card's Work 2 ("`begin_map_phase(&mut buf)` (sets `map_started`, copies the in-flight register …)") and Work 6's M0 order put the refusal before the drain. The code follows the card. The spec wins, so **the orchestrator amends Work 2 and M0 before the rework**. This is not a spec conflict: the spec is unambiguous.
- Fixing either half alone fails the probe. FIX-LOOP is above. FIX-START, which moves `map_started` but keeps the loop, still skips B and returns `0x16`.

**The remedy, as the gate verified it (variant FIX-ALL).**
- The loop visits every entry and skips an empty one.
- `begin_map_phase` only copies the register.
- `map_started` is set once the drain is done (FIX-ALL sets it at M1's `sort`).
- After the data phase no new epoch-`k` LPID write can begin: D1 left no dirty frame of content epoch `≤ k` that is not in flight, and D2 left no LPID copy. So the later start accepts nothing a correct build should refuse.
- Results: P1 passes. P2 passes 5 of 5: C's first event is `MapDrainWait` on B's frame, B is `Ok`, nothing is poisoned, and page 6 reads `0x86`. `ck_map`, `ck_unit`, `ck_race`, the five `wb_*` and the three `fs_*` all pass unchanged.
- MapLeaf writes in flight were never at risk: M4 waits on the claimed copy's latch, or on the victim's frame latch, whatever the drain did.

**Required with the fix.**
- A test in `ck_map` of P2's form, with S2's read-back.
- Two card mutants that must fail it:
  - DRAIN-STOPS-AT-HOLE: the drain ends at the first empty entry;
  - STARTED-BEFORE-DRAIN: `map_started` is set at `begin_map_phase`.
- Today no test reaches the drain at all. The sweep's SM03 (the drain waits on nothing), SM04 (a drained frame pinned but never latched) and SI08 (the register not copied) survive every binary.

## 4. RW-2: a conversion lost a kill — required

- Work 8 converted `ck_unit::data_phase_unlinks_middle_copy`:
  - MapLeaf 1's pre-touch leaves a map copy that D2 passes over;
  - `pool.step2_map()` is inserted before the test's check "a claim after the data phase meets no copy".
- The map phase's own unlink of that copy, the newest, resets the copies' list that D2 corrupted. So A-3c-C-B's SR08 (`link_newest` leaves the slot's `older` link unset; verdict A-3c-C-B-F1 (b)) no longer fails the test:
  - on the base `c4bc6013` it is caught, at `ck_unit.rs:2395`, the claim's `unwrap` on `Err`;
  - on the tip it survives.
- SR23 is still caught on both.
- This is against Limit 3: "each keeping every assertion it can".
- Restore a check of the copies' list between D2 and the map phase, so that SR08 and SR23 both fail the test again. For example, the claim after D2 must take MapLeaf 1's copy, at index 3, and meet no other; its record then feeds the map phase. The form is the implementer's.

## 5. The rest of the review

- **M1.** `sort` permutes the records and their pending marks in place by the cycles of a stable order, and rebuilds the index in place. It allocates nothing. `get` searches the sorted prefix by binary search and scans the tail. `lpid_records` takes the prefix's partition points.
- **M2.** `ancestor(0, L_k)` follows `children[0]` down to `(L_k, 0)`. A level added in epoch `k+1` is never walked.
- **M3.** The walk is post-order and holds one latch at a time.
  - M3.1 builds from `image_refs` at level 1 and from `refs` (the children's image refs) at level ≥ 2.
  - M3.3 writes iff a child was written, or the page has no image ref and is the recorded root or holds a non-null ref.
  - `set_image_ref` sets the root's image ref in the root tuple, under the root's latch, after re-reading the root. A growth meanwhile sends it to the new root's `refs[0]`. Any other page's goes in its parent's `refs[c]`.
  - A page is marked built whether written or not.
- **M4.** (i)–(v) and the re-check follow Work 6 in order: the table unless `seen_newer`, then the reserve, `MapRecheckLooked`, the list unless the base is a record, and `cr` field for field.
  - A null base's re-check is made in the hold of the latch that chose.
  - The take points are under the frame's latch for a frame, and under `I`'s latch with the table checked for a slot or a null base.
  - For a copy, the take comes after `MapReturned`, as Work 6 (i) words it. That is safe: once a copy exists the MapLeaf's frame is at `k+1`, so no writer copies it and no evictor records it, and the copy is detached.
  - Each slot read is `verify`ed against its position's id.
  - The (v) comparison is exact. The sweep's SS21 (`≤` for `<`) is caught.
- **M5.** A MapLeaf is written iff its content epoch is `k` or a record names one of its entries. The records are applied, and the header carries epoch `k`.
  - Under `I`'s latch: the image ref, the built mark, at most two records, and `free_rewritten` of each record that is neither the current ref nor pending.
- **M6.** The recorded root's ref (null is `Internal`), then `close`.
  - The map phase sets no current ref, no frame's dirtiness and no LPID entry.
  - Its errors are raised before what they occur under is released. The unraised `?`s are on calls that raise their own XX000: `pin_resident`, `frame_of`, `wait_settled`, the latch, and the reserve's helpers.
- **Touch check and copy predicate.** At `e − 1`, go on iff taken, read under the MapLeaf's latch. Below that, go on. `needs_epoch_copy` answers `true` exactly where the touch check refuses.
- **E2′'s `taken` case and E6.** `taken` is read under the victim's latch, and the MapLeaf's record is `append_pending`. E6 fires `MapLeafRefSetting` after the victim guard drops, holding the pin and the gate. `set_mapleaf_ref` reads `names` and clears the pending mark in the hold that sets the ref.
- **S4's MapLeaf clause.** `supersede_mapleaf` and `WbOracle::wrote_mapleaf` both follow §4.4's sentence.
- **Lock order.** Under `I`'s latch only the table, reserve, list and slot mutexes are taken, and each is a leaf. The map phase never waits on a latch while holding one. A claim holds the copy's latch and its MapLeaf's, and no MapInner's.
- **Limit 5.** The buffers are made through the seam in the write-back constructors: one page per level for the least `n` with `f^n ≥ 2^64` (32 at fanout 4), and the register's copy at `threads + 1`. A level-1 MapInner gets its image refs at its making.
- **The oracle.** `EpochOracle` and `s2_read_image` are written from §1 and §13. They read through `WbFile::peek` and A-2's codecs, never the pool, and compare the mapped set and every marker in full.
- **Work 8's other conversions.** Each is the S3 pre-touch, or an exact re-statement of the reserve after it: `data_phase_copies` names the added copy field for field. `touch_check_table`'s (a) is now the refusal on its own fixture, and (a′) is the pre-touch.

## 6. Mutants

Each mutant ran on its own fresh `git archive | tar -x -m` extract with `nucleus/v2` beside it, on a copy of a pristine target with `nucleus-store`'s artifacts deleted, against the named test binary only.

| Row | Form | Result |
|---|---|---|
| 1 TAKEN-NEVER | (a) `ImageList::taken`; (b) `State::taken` | caught: `taken_rules` (both) |
| 2 TOUCH-CHECK-DIRTY-ONLY | the touch check and the predicate pass a clean MapLeaf at `e − 1` | caught: `taken_rules` |
| 3 TAKEN-BEFORE-READ | (a) the take at the choice | caught: `taken_after_read` 2/2 |
| 3 | (b) the take between `MapSourceSlot` and the read | `taken_after_read` passes 2/2; caught by `ck_map::recheck_order` (NIT-4) |
| 4 SLOT-NO-RECHECK | | caught: `taken_after_read` 2/2 (XX001) |
| 5 EPOCH-K-HOME-CURRENT | | caught: `map_dirty_mapleaf_home` (XX001) |
| 6 S4-MAPLEAF-NEVER | | caught: `mapleaf_home_freed` |
| 7 S4-MAPLEAF-IGNORES-LIST | | caught: `listed_home_kept` |
| 8 IMAGE-REF-UNSET | | caught: `image_refs_set` |
| 9 ROOT-IMAGE-NOT-MOVED | | caught: `root_image_moves` |
| 10 INNER-FROM-CURRENT | | caught: `map_inner_from_image_refs` |
| 11 MAP-ABANDON-UNCHECKED | | caught: `map_refuses_after_abandon` |
| 12 MAP-LIST-SLOT-NOT-FREED | | caught: `map_frees_rewritten_list_slot` |
| 13 MAP-HOME-SLOT-FREED | | caught: `map_frees_rewritten_list_slot` |
| 14 E2-TAKEN-RECORDED | | caught: `taken_rules` |
| 15 GROW-NO-MOVE | | caught: `root_image_moves` |
| 16 RECHECK-IGNORES-RECORD | (a) the post-read re-check; (b) both re-checks | caught: `recheck_sees_record` 2/2 (both) |
| 17 PENDING-HOME-FREED | | caught: `pending_home_kept` 2/2 |
| 18 M5-FREES-ONE-RECORD | (a) first releasable record; (b) first record only | caught: `map_frees_rewritten_list_slot` (both) |
| 19 RECORD-AFTER-TAKE-ACCEPTED | | caught: `record_after_take_refused` |
| 20 RECHECK-RECORD-FIRST | (a) post-read; (b) both re-checks | caught: `recheck_order` 2/2 (both) |
| 21 NULL-BASE-UNCHECKED | | caught: `null_base_rechecked` 2/2 |
| F4-LIVELOCK | `take_candidate`: a clean victim is `Busy` | caught: `flip_pending_needs_own_pass` 12/12, every run a failure at `fs_race.rs:676`, none a timeout |

**The gate's own.**
- **G1 (RW-1).** P-DRAIN, the probe on the unmodified tip: a defect, section 3.
- **G2 = sweep SS07.** The frame take moved after the frame's latch is released (SF-C9's frame take). It survives: contention only, F3.
- **G3 = sweep SE01.** E6's `listed` read before `I`'s latch (OP-C3). It survives: contention only, F3.
- **G4.** SR08 and SR23 re-run on both the base and the tip: section 4.

## 7. The systematic sweep

**What ran.**
- 102 forms over `step2.rs`'s map phase (M0–M6), Work 2's list calls, `touch_check`, `needs_epoch_copy`, `supersede_mapleaf`, `free_rewritten`, E6's `listed` and the growth's move.
- The categories are A-3c-C-B's seven, plus (8): `cr` and `ir` swapped in (v), and each `≤ k` / `== k` test.
- Each form ran on its own extract and target against `ck_map` ×2, `ck_unit`, `wb_unit`, `wb_slots`, `wb_floor`, `ck_race` ×2, `wb_race` ×2 and `wb_harness`, stopping at the first failing binary.
- The full table is `~/.cache/nv3-review/gate-A-3c-C-C/sweep-table.md`, with each judgment in `sweep-class.json` beside it.

**Two re-runs.**
- SS08 first hit a 300 s per-binary limit on `wb_harness`, whose own run takes 340–430 s on this host. Re-run with 900 s, it survives all 8 binaries.
- ST03's first form did not build. Its corrected form, ST03-r, survives.

| Result | Count | Forms |
|---|---|---|
| caught | 46 | SM07 `map_dirty_mapleaf_home`; SM08 `root_image_moves`; SM10 `map_dirty_mapleaf_home`; SW02 `image_refs_set`; SW03 `newer_current_home`; SW04 `map_inner_from_image_refs`; SW05 `map_dirty_mapleaf_home`; SW06 `map_phase_basic`; SW07 `empty_image_root`; SW12 `map_dirty_mapleaf_home`; SL01 `map_dirty_mapleaf_home`; SL02, SL03 `map_inner_from_image_refs`; SL07, SL08 `map_dirty_mapleaf_home`; SS02 `null_base_rechecked`; SS03 `recheck_sees_record`; SS05 `map_dirty_mapleaf_home`; SS16 `null_base_rechecked`; SS20 `newer_current_home`; SS21 `map_dirty_mapleaf_home`; SS22 `newer_current_home`; SS23 `empty_image_root`; SS24 `null_base_rechecked`; SS28 `taken_after_read`; SI01 `record_after_take_refused`; SI02 `null_base_rechecked`; SI03 `map_inner_from_image_refs`; SI05, SI07 `record_after_take_refused`; SI13, SI14, SI15 `listed_home_kept`; SI16 `map_dirty_mapleaf_home`; SI20 `map_inner_from_image_refs`; SI21 `map_refuses_after_abandon`; SI22 `pending_home_kept`; ST01 `map_inner_from_image_refs`; ST02, SP02 `taken_rules`; SF03 `listed_home_kept`; SE02 `map_frees_rewritten_list_slot`; SE03, SE04 `pending_home_kept`; SG01 `root_image_moves`; SG03 `empty_image_root` |
| caught only by a hang (F2) | 3 | SS12 (the re-check's table look ignores `seen_newer`), SS15 (the list look also for a record base), SS25 ((iv) skipped): `ck_map` past the per-run limit in both runs |
| equivalent | 24 | SM01, SM02 (preconditions a flip establishes); SM09 (the recorded root always ends with a ref); SW08 (only a growth makes a MapInner holding a child's image ref without its own: one growth in epoch `k` makes the recorded root, two need the lower level's new MapLeafs, which are written); SW09, SW11 (extra empty map pages); SW10, SI06, SI11 (`is_built` of level ≥ 1, which no record names); SL04 (an unwritten MapLeaf below `k` has an image ref); SL10, SL11 (an unwritten or null-base MapLeaf has no map record); SL12 (one hold of `I`'s latch); SL14 (a record's slot is current only when E6 set that record's ref); SS01 (a taken copy is detached, and its MapLeaf's frame is at `k+1`); SS08 (a spin back to (ii)); SS09, SS10 (the slot re-check repeats the reserve and table looks); SS14 (a current-home base is content epoch `k`, so a move makes a copy or a record, which the re-check sees); SS19 (a null-base MapLeaf is new in `k+1`); SI04; SF01, SF02 (defensive refusals); ST03 (content epochs never pass `e`) |
| report hook | 5 | SM05 `MapPhaseStarted`, which A-3c-C-D variant 15 pauses on; SM06 `MapDrainWait`, which RW-1's test observes; SW13, M3.3's `MapBuilt`; SL13, M5's `MapBuilt`, a fallback arm only; SS27, the post-read `MapRecheckLooked`, which only places a broken order's window |
| contention only (F3) | 7 | SS06, SS07 (the frame take), SS11 (the re-check's table look), SS17 (the null base's list look), SE01 (E6's `listed`), SS04 (the copy's frame returned before its latch is released), SG02 (`set_image_ref`'s root re-read) |
| finding: RW-1 | 3 | SM03, SM04, SI08 |
| finding: F1 | 14 | SL05, SL06, SI17, SI18 (a record of a MapLeaf's first or last LPID is never read back); SS13 (the post-read re-check's reserve look); SL09, SI09, SI10, SI12 (an E6 after M5 keeps a record slot: a leak); SS18 (the null base's re-check order); SS26 (M4's `verify` on a damaged slot); SI19 (`get`'s tail after a non-empty sort); SP01 (the copy predicate below `e − 1`); SW01 (a level-2 MapInner's last child) |

**SS13 matters most among them.**
- Dropping the post-read re-check's reserve look builds a MapLeaf from its image or record base while an unclaimed copy, made after M4 (i)'s look, holds its epoch-`k` content.
- That copy then stays in the reserve, where the next map phase's (i) would take it as the MapLeaf's source.
- No test here, and no A-3c-C-D variant, keeps the copy unclaimed through C's re-check. In 9.12 and 9.13 Y claims it, and the list look then covers the loss.

## 8. Work 10b (A-3c-C-B-F4): delivered

- **The bound.** After `drop(victim)` the controller now reports `SweepEnded`. `SweepStep`s are still skipped uncounted. The test fails once T has ended more than `PASSES_AFTER_RELEASE` (4) passes after the release without its `Done`.
  - Requirement (i): F4-LIVELOCK fails it 12 runs of 12, at `fs_race.rs:676`: "T's event after its second look was Seen(SweepEnded …), not its end". None hangs.
  - Requirement (ii): the fixed test passed 2,000 runs of 2,000, 16 at a time, at a 1-minute load of 37 to 58, beside six mutant builds. The binary was built from a fresh extract of the tip.
  - A correct build ends at most two passes there: the one in progress at the release, then the look that takes C.
- **The dead count.** The dead `others` count is gone.
- **The register tests.** Both own their pool behind an `Arc`, which the hook shares, and set the hook to `None` before they end. No `Box::leak` remains.
- **Assertions.** Every assertion of case (a) is kept.
- **Status.** A-3c-C-B-F4 is delivered on this branch, and closes when A-3c-C-C merges.

## 9. A-3c-C-D (revision 3), variants 14–19

The gate traced each variant through this card's code and its hooks. Every one is placeable as written.

- **14 (take).** C pauses at `MapSourceSlot`/`MapLeaf(3)` having chosen `h3`. X's copy is made, since `taken_to` is 3, and pages under MapLeafs 0–2 go on, since they are taken. C's re-check finds the copy.
- **15 (claim).** `MapPhaseStarted` fires after the register's copy. Y's claim registers after it, and C's (i) queues on frame `N` (`LatchQueued`).
- **16 (record).** `MapSourceFrame` fires after the copy look and before the frame look (ruling E1). C's choice is the image ref, which gives `Arrived(MapSourceSlot)` first. Its re-check finds Y's record.
- **17 (order).** C's post-read re-check meets Y's `Claiming` copy before `MapRecheckLooked`, so `LatchQueued` comes first. The record base's re-check reaches `MapRecheckLooked` next, as the variant expects.
- **18 (null).** The null base's re-check finds the claimed copy, and C queues on frame `N`.
- **19 (pending home).** `MapLeafRefSetting` fires after the victim guard drops, with the pin and the gate held and no latch. That meets Work 0 (b) of A-3c-C-D. "The frame is deregistered" there reads as having left the in-flight register: the frame stays in the page table, pinned, until the ref is set, which is §4.1's two-step write, and that is how C "takes M from its clean frame".

RW-1's remedy changes none of these: variant 15 holds C at `MapPhaseStarted`, after the copy, where it fires now. **No A-3c-C-D follow-up arises from its variants as written.** Two gaps are A-3c-C-D's if this rework does not take them:
- F1's SS13 and SS18 forms, which no variant places;
- an LPID victim in flight at the drain, which RW-1's required test covers here.

## 10. NITs

- NIT-1: Work 0 (b) names S-STORE 7.26. The base is 7.27, accepted in section 2.
- NIT-2: `SlotAlloc::free_rewritten` refuses with `StoreError::Invalid` where the card says `Internal`. Both are XX000, and `supersede` uses `Invalid` for the same refusals.
- NIT-3: M6 reads the root's image ref through the unchecked diagnostic `Pool::image_ref`, not `image_ref_checked` (BUF-CHECK). This is harmless: `poison.check()` comes just before it, and `close` checks again.
- NIT-4 (the worker's ESCALATE 2): TAKEN-BEFORE-READ's second reading passes `taken_after_read` and is caught by `recheck_order`. The card's own kill text reads the take at the choice, which `taken_after_read` catches. Not a defect.
- NIT-5: the final RESULT has no items 5 and 6 (the earlier cards' files and the conversions). Its author says the Work 8 conversions were not re-read one by one. The gate reviewed each (section 5; RW-2).
- NIT-6: 9.16 pauses at the map phase's first allocation, not at "the next `MapSourceFrame`". That is a stronger placement (taken and not built), and it is accepted.
- NIT-7: RESULT item 4's "15 rows" against the card's 21 rows is stale card text. The worker reported 21.

## 11. Follow-ups

- **A-3c-C-C-F1: the sweep's deterministic test gaps.** Tests only. The rework should take them, as A-3c-C-B's rework took its F1; otherwise A-3c-C-D takes them.
  - (a) A record for a MapLeaf's first and last LPID (`4i` and `4i+3`) is applied and read back through S2. Today every read-back record is an interior one. Kills SL05, SL06, SI17, SI18.
  - (b) The post-read re-check's reserve look alone finds a copy. Use 9.12's form with no claim: X's copy, made after C's look, must be MapLeaf 0's source, and page 1 must read `0xB1`. Kills SS13.
  - (c) OP-C3's other order: an E6 that supersedes a record slot after M5 built the MapLeaf frees it at once. A pause at M5's `MapBuilt` places it. Today such a slot leaks until a reopen. Kills SL09, SI09, SI10, SI12.
  - (d) The null base's re-check order: 9.13's form on 9.14's fixture, with Y released at C's `MapRecheckLooked` or `LatchQueued`, whichever comes first. Kills SS18.
  - (e) A source slot damaged with `WbFile::poke`: `step2_map` gives XX001 (class `DataCorrupted`) and poisons. Kills SS26.
  - (f) `get`'s tail after the sort: 9.12's form with a page dirty at the flip, so that the sorted prefix is not empty when Y's record lands in the tail. Kills SI19.
  - (g) `copy_predicate_table`: a MapLeaf at content epoch `e − 2` after two checkpoints answers `false`. Kills SP01.
  - (h) A level-2 MapInner with all its children walked. Kills SW01; A-3c-C-D's variant 7 also covers it.
- **A-3c-C-C-F2: M4's retry loop has no step budget in single-threaded tests.**
  - SS12, SS15 and SS25 make M4 loop forever, and `ck_map` ran past the gate's per-run limit in both runs.
  - `gate.sh` has no per-test timeout, so such a regression would hang a gate instead of failing it. The precedent is A-3c-C-B-F4.
  - The fix: give the single-threaded `ck_map` tests a hook guard that panics once one MapLeaf's M4 has fired `MapSourceFrame` or `MapSourceSlot` more than a small count. A-3b-0's `hook_sweep_budget` is the model.
- **A-3c-C-C-F3: contention-only orders that no test places.**
  - The orders:
    - SS06 and SS07: the frame take under the frame's latch (gate-own G2);
    - SS11: the re-check's table look;
    - SS17: the null base's list look;
    - SE01: E6's `listed` read in `I`'s hold (gate-own G3);
    - SS04: the copy's frame returned only after its latch is released;
    - SG02: `set_image_ref`'s root re-read.
  - No hook lies between the two steps each mutant swaps, and A-3c-C-D's card names none of them.
  - The fix: a model-checker probe, as the A-3c-C-B gate's `probe_claim` did, or new hooks, in A-3c-C-D or A-3c-C-E.
