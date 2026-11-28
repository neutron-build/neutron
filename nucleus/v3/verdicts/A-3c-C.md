Card: A-3c-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (max)
Gate-session: claude-code session da62db45-cfa3-4b03-bbd7-3f5db31166d4 (T3 Code review sub-agent, the P gate of record for A-3c-C, tier R, effort max; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card (revision 2), the two GLM 5.4 runner attempts (to d871dbff), nor the GLM rebase (2a2fcac5 and 5e7f0550), and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 5e7f0550fbef49581a327010b889cc96e5c2063e
Mutants: card rows 1-10, each on its own fresh extract, all caught at the test each names on 2 of 2 runs: RESERVE-NOT-EXCLUDED, RESERVE-AT-FRONT-UNREPORTED -> reserve_split; LIST-DUPLICATE-ALLOWED, LIST-OVERFLOW-ALLOWED, FLIP-NO-LIST, MAP-KEY-AS-LPID -> image_list_rules; ADVANCE-EPOCH-OVER-RECORDS -> flip_refuses_open_list; KEPT-NO-UNHELD -> kept_write_wakes_waiter (Deadlock in 1000/1000 executions on both census runs; unmutated census 0/1000); RECORD-BYTES-STALE -> image_record_bytes_bound; LIST-ALLOC-LAZY -> list_reserved_at_open | card evidence MAPPIN-KEPT -> t_pool_floor_scattered, at its setup (wb_floor.rs:157), not at G's fourth acquisition | sweep 66 over alloc.rs (7), imagelist.rs (38), Work 1's build and reserve diagnostics (17), Work 5's advance_epoch (4): 47 caught, every one at a single-threaded ck_unit test; 19 survive: 7 equivalent (SI07, SI15, SI23, SI36, SB07, SB10, SB11), 2 order-only (SB05b, SB06), 2 test-seam-only (SB03, SB04), 2 BUF-CHECK halves (SI30, SI31), 1 at u32::MAX (SG02), 5 on the allocation seam (SA01, SA02, SA06, SA07 -> A-3c-C-F1; SA04 NIT) | own: OWN2 RESERVE-AT-FRONT (consistent) caught, OWN4 KEPT-NO-UNHELD at E5 only caught (1000/1000 Deadlock, both runs), OWN5 abandon-over-records caught; OWN1 LIST-CAPACITY-SHORT UNCAUGHT (finding, A-3c-C-F1); OWN3 KEPT-NO-UNHELD at E6 only survives (0/1000, NIT) | Work 10 regression: 20 mutants of A-3c, A-3c-B and A-4a on the changed fixtures, each caught by the test that judged it before (freeset fixture 3 x 1000/1000; dirty_pin_end 2 x 300/300; C06 on poison_wait_flip 1000/1000, and on t_poison_wakeup_race_flip 0, as verdict A-3c-B recorded; SW-W07 1000/1000 runs, unmutated 1000/1000 pass)
Followups: A-3c-C-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `5e7f0550fbef49581a327010b889cc96e5c2063e`.

The card builds what it says, against S-STORE draft 7.26 and R-1-memory draft 3:
- the epoch-copy reserve's `R_EPOCH` frames `[N, F)` set apart, `Reserved` from construction (§5.6 "Reserve", §5.4's count, R-1-memory §4.3);
- the allocation seam and the image-record list, reserved at construction (§13 step 2, §5.7);
- the flip that opens the list, and refuses over a list that holds records (§13 step 0 item 2, §15 S1 as 7.26 words it).

The evidence:
- The scaffold's fresh gate passes (`GATE EXIT=0`).
- All ten card mutants are caught at the tests they name, each on its own fresh extract. KEPT-NO-UNHELD deadlocks in 1000 of 1000 executions on both census runs.
- The systematic sweep ran 66 mutants: 47 caught, each at a deterministic `ck_unit` test, and 19 survive. Each survivor is shown equivalent, order-only, reachable only through a test seam, or is part of F1. Of the gate's five own mutants, three are caught. OWN1 is a finding (F1), and OWN3 a NIT.
- Work 10's fixture updates weaken no earlier kill. Re-run on the tip, the 20 mutants of cards A-3c, A-3c-B and A-4a whose tests use a changed fixture are each caught by the test that judged them before:
  - C06 still survives `t_poison_wakeup_race_flip`, exactly as verdict A-3c-B recorded, and is caught 1000 of 1000 by its judge `poison_wait_flip`.
  - Where a fixture changed in structure, the kill holds in every execution: 1000 of 1000 for the freeset fixture's three mutants, and 300 of 300 for each end of `dirty_pin_end`.
  - The rebase's test kills SW-W07 in 1000 of 1000 runs.

The four rulings the brief asks for:
- **Ruling 1:** Work 0 (a)'s STOP is cleared for this card. Draft 7.26 changed three of its six sections, but nothing this card built conflicts with the new text.
- **Ruling 2:** the rebase's change to `wb_race.rs` is Work 10's rule exactly, and weakens no assertion.
- **Ruling 3:** `kept_write_wakes_waiter`'s runtime is a NIT, not a defect.
- **Ruling 4:** the reserve, the list, the flip and every new raise site conform.

One follow-up, **A-3c-C-F1**: `IMAGE_RECORD_BYTES` = 48 is not the upper bound its doc and its test claim, because the index the card itself pins costs 3 to 5 `Option<u32>` a record, not 2. The constant feeds only the reported `o_frame`, which nothing sizes memory from yet. The same follow-up covers two detection gaps in the list's allocation:
- the list growing after open, from a reservation short of `F`, is invisible to every test, since the seam sees only allocations made through it;
- the seam's own refusal is pinned by no test.

## 1. The gate run (GATE-PROMPT step 1; FAST-TRACK §3.2)

**The extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id is `3339c669d39ca92596c7527baef32590e4d7f276`. Neither extract failed.

**The command.** The script ran on the full tip id, at once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C`. `/tmp` had 16 GB free, so TMPDIR was left at its default. It ran from 15:18:47 to 15:38:22.

**The output.** stdout, verbatim except for the test lines between:
```
fresh-gate: commit 5e7f0550fbef49581a327010b889cc96e5c2063e
fresh-gate: base 3339c669d39ca92596c7527baef32590e4d7f276
fresh-gate: checks passed (5092 files hashed in 2.77 s)
fresh-gate: 2 file(s) matched through their eol conversion
...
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
stderr was empty and the exit status was 0.

**Load.** The load average was 10 to 20 during the run. None of FAST-TRACK §3's known load or zombie rows could fire, because the enforcement step was skipped. One run was enough. The extract directory was removed afterwards.

## 2. Scope (step 2)

`git diff nucleus/v3-scaffold...HEAD --stat` lists 16 files, each on the Touch-only list:
- `src/lib.rs`;
- `src/buf/`: `alloc.rs` and `imagelist.rs` (new), `pool.rs`, `wb.rs`, `gate.rs`, `sizing.rs`, `mod.rs`;
- `tests/`: `ck_unit.rs` (new), `wb_harness.rs`, `wb_floor.rs`, `wb_race.rs`, `wb_slots.rs`, `wb_unit.rs`, `fs_harness.rs`, `fs_race.rs`.

Nothing is in a protected path. `tests/wb_support/` and `fs_unit.rs` are unchanged, and `fs_unit.rs`, which Work 10 names, passes unchanged in the fresh gate.

On a fresh `--no-local` clone of the tip, Acceptance lines 5 and 6 both exit 0. The worker's ESCALATE 1 (line 5 failing at the Base) was made against a filter without the line-number field. The card's line as it now stands has `'^[^:]*:[0-9]+:[[:space:]]*//'`, which drops the three comment lines it named.

The limits:
- **Limit 1:** `buf` changes only in `alloc.rs`, `imagelist.rs`, Work 1's `build` and the reserve diagnostics in `pool.rs`, Work 5's `advance_epoch` in `gate.rs`, Work 2's constants in `sizing.rs`, and the docs and `mod`/`pub use` lines in `mod.rs`. `wb.rs` gains the `Sums`/`Built` plumbing that sizes the list from the pool's sums before the state is built. It keeps card A-3c's order of refusals, so `poison_constructors_unmarked` still gets `Invalid`. `evict.rs`, `acquire.rs`, `frame.rs` and `table.rs` are untouched.
- **Limit 2:** every changed line of `lib.rs` is `//!` (Acceptance line 6).
- **Limit 4:** every new test is a top-level `#[test]`. No new line contains `sleep`, `timeout`, `Instant`, `SystemTime`, `Duration` or `yield_now`, and no helper outside a test unwraps. `image_key_hash` and `image_list_seams` go beyond the card's list. They are allowed, and for 17 sweep mutants they report the first failure (§4).
- **Limit 6:** across every added line of `src/`, there is no `unwrap`, `expect`, `panic!`, `debug_assert`, `unsafe`, `allow`, TODO, unchecked `as`, `std::sync` beyond `Arc`, or `std::thread`. Clippy passed in the fresh gate with `-D warnings`.
- **Rule 8 (Host smoke):** the card has no Host smoke section, and nothing in the diff names `systemd`, a bus socket or a process spawn.

**The rebase.** `git range-diff 4abe2f08..d871dbff 3339c669..2a2fcac5` marks all four of the worker's commits `=`: the rebase carried them over patch-identical. It added one commit, 5e7f0550, which touches `tests/wb_race.rs` only (ruling 2).

## 3. Rulings

### Ruling 1: Work 0 (a)'s STOP condition (S-STORE 7.25 → 7.26)

**What the card asks.** Work 0 (a) accepts draft 7.25 (sha256 246ecc38…), or a later draft with no change to six sections:
- §5.2;
- §5.6 "Reserve";
- §5.7;
- §13 step 0 item 2;
- §13 step 2's first paragraph;
- §15 S1.

**What happened.** The worker ran on 4abe2f08, which carries 7.25, so the STOP did not fire for it. The rebase onto 3339c669 brought draft 7.26 (card S-OMICRON; sha256 7c76f897… on the scaffold). A word diff of 7.25 against 7.26 shows the following.

**Three of the six sections changed:**
- **§5.2.** One sentence is added (SF-C12): "A dirty victim whose content epoch is below `k` is written with no record". This card writes no previous-epoch victim. E2's pass-over (`EvictOutcome::PrevEpoch` for `ce < e`) is unchanged, as Work 6 says. The sentence governs A-3c-C-B's E2′.
- **§5.6 "Reserve".** One passage and one mutant are added (SF-C9): a claim keeps its copy findable until the copy's record is in the list, and the map phase waits on a claimed copy's latch (CLAIM-UNLINK-BEFORE-RECORD). This card builds no draw, claim or install. The sentence it builds, "Epoch copies come from the `R_EPOCH` reserve", is unchanged.
- **§15 S1** (SF-C10, SF-C11), four changes:
  - The A-3c clause now reads "On row A-3c's cards before A-3c-C-C". This card comes before A-3c-C-C, so the clause holds, and `cmap::touch_check` is unchanged.
  - "From A-3c-C on it opens one." Work 5 opens the list.
  - A second stand-in flip over a list that holds no record abandons the first image. `open_for` re-opens such a list. The map phase's later refusal comes with A-3c-C-C, whose Work 2 has `open_for` set `abandoned` on an empty re-open.
  - A second flip over a list that holds a record "is refused with XX000 and `e` is unchanged". `open_for` refuses it with `Internal`, raised, before `e := e + 1`, and `flip_refuses_open_list` pins this.

**The other three are unchanged:** §5.7, §13 step 0 item 2, and §13 step 2's first paragraph. 7.26's change to step 2 is in the map-phase bullet, which this card does not build.

**One more check against 7.26's S1 wording.** S1 says the stand-in flip "records the map's root and its level, opens image `k`'s image-record list and sets `e := k+1`". `s1_flip` does exactly that, in that order: `gate_exclusive`, then `record_image_root`, then `advance_epoch`, which calls `open_for(k)` and then sets `e := k+1`.

**Ruling: the STOP is cleared for this card.** Nothing it built conflicts with draft 7.26.

### Ruling 2: the rebase's change to `wb_race.rs` (5e7f0550)

**What the commit changes.** Only `tests/wb_race.rs`, card A-4a's `latched_pin_restarts_for_flip`:
- its two `stats()` tuples `(free, reserved, loading, orphan)` go from `(0, 0, 0, 0)` to `(0, 3, 0, 0)`;
- the first tuple's message, and the doc comment, are reworded.

**It is Work 10's rule exactly:** "an expected `stats()` tuple moves `R` frames into `reserved`", and at `F` 18, `R` = `n + 2` = 3. The fill loop, "until the free list is empty", is untouched, and `free` stays 0. It now fills the 15 ordinary frames.

**No assertion is weakened:**
- The reserve's 3 frames are a constant of the pool. So `reserved == 3` says what `reserved == 0` said: no controller reservation is outstanding.
- A leaked reservation would make it 4.

**Measured:**
- A-4a's own kill for this test, SW-W07 (`is_nothing` ignores `latched`), on the tip: it fails 1000 of 1000 runs, at `wb_race.rs:1109` ("T returned before any `Restarting` fired"; A-4a's `:1098`, moved by 5e7f0550's added lines).
- The unmutated test: it passes 1000 of 1000 runs.

### Ruling 3: `kept_write_wakes_waiter`'s runtime against Limit 7's 60 s

**Measured alone,** with the pristine debug binary, under `systemd-run --user --scope -p CPUWeight=10000`, at a load average of 6 to 8. User time equals wall time in every run, because the test is single-threaded under shuttle:

| How it ran | Time |
|---|---|
| unpinned, three runs | 52.9 s, 35.1 s, 72.4 s |
| pinned to a P-core thread (`taskset -c 2`, `-c 4`) | 43.8 s, 35.7 s |
| pinned to an E-core (`taskset -c 8`) | 91.8 s |

**Other measurements of the same test:**
- the worker: 23.3–26.8 s;
- the rebase: 178.8 s, under heavy load;
- the fresh gate: over 60 s, run beside the binary's 7 other tests (binary total 145.07 s).

**Why it varies.** The host is an i5-13500H: CPUs 0–7 are P-core threads at up to 4.7 GHz, CPUs 8–15 are E-cores at up to 3.5 GHz, and the governor is `powersave`. The test's work is fixed: 1000 PCT executions at seed `0xA3CC_0101`, which is the harness's sampling floor. Its time is set by the core it lands on and the contention there.

**Ruling: NIT, not a defect.**
- On a quiet P-core it is within 60 s.
- On an E-core, or under load, it is not.
- Limit 7 itself says "over budget, report it and change no bound".
- Nothing in the test or the build depends on time. FAST-TRACK §2 makes REWORK a defect's remedy, and a runtime budget is not a defect.

The NIT line is in §5.

### Ruling 4: correctness against S-STORE 7.26

**The reserve set apart** (§5.6 "Reserve", §5.4's count, R-1-memory §4.3):
- `Pool::build` takes `R` from `sizing.r_epoch` for a pool with write-back state, and 0 for `Pool::new` and its twins. Below the minimum, `PoolSizing::below_minimum` gives `R_EPOCH_min = n + s + 1`.
- It refuses `R ≥ F` with `Invalid`, before any of the pool's own allocations.
- It stacks `[N−1, …, 0]` under `[N, F)`, then takes the top `R` off with the table's own `reserve_free`. Each of those becomes `Reserved`, with no key, no count and its reference bit clear. No `FrameReservation` is made for one, so none ever returns to the free list.
- `stats()`'s free-list check holds. The clock and A6′ pass over a frame that is not `Resident`. `has_unpinned_resident`, `pin_frame`, `try_victim` and `frame_of` answer none for a reserve frame.
- `N = F − R_EPOCH` still covers §5.4's per-thread terms and `R_MAP`: R-1-memory §4.5 gives `3n(H + 2) + R_EPOCH + R_MAP ≤ F`, and `sizing.rs` pins it.
- The numbers Work 0 (c) asks for, computed by the gate: `R` = 3, 4, 5 and `N` = 15, 28, 41 at `F` = 18, 32, 46; `R` = 5 and `N` = 89 at `F` = 94. `reserve_split` asserts each of them.
- Work 0 (d), by the gate's own arithmetic: with Work 10's fill, `t_pool_floor_scattered` gives G R-1-SPEC's 33 obtainable frames (`O` = 89 − 42 − 14 ≥ 21), and MAPPIN-KEPT leaves 3.

**The image-record list and its allocation hook** (§13 step 2, §5.7):
- **Keys:** `ImageKey` keys a map page apart from an LPID, and its one constructor is `ImageKey::map`.
- **Refusals:** `append` refuses, each with `Internal` raised before the leaf mutex is released, a list that is not open, an `F + 1`st record (against `next.len()` = `F`, not the vector's capacity), and a second record for a key.
- **Storage:** all four arrays are made through the seam at construction, before the pool exists.
- **The leaf rule:** under the list's mutex the code touches only the list's arrays and the poison mark, which is one atomic store (§9.2 item 1). No latch is taken, no hook fires, no I/O is made and nothing waits.
- **Gaps:** two, in F1 below. The bound's constant is wrong, and nothing detects growth after open: the build reserves exactly `F`, but no test would notice if it did not.

**The flip opens the list** (§13 step 0 item 2; 7.26 S1, SF-C10, SF-C11): the order is the card's.
1. The `u32::MAX` refusal, which changes nothing.
2. `open_for(k)`, under the gate's mutex, with the list's mutex nested inside it.
3. `e := k + 1`.

Over a list that holds records the flip is refused: XX000, raised, with `e` unchanged. An open, empty list is re-opened, as 7.26 S1 says. A pool built with `Pool::new` is unchanged.

**Fail-stop:**
- **BUF-CHECK:** `open_for`, `append`, `register`, `deregister` and `close` check the mark before the mutex and again under it. A mark found under the mutex gives it back before the `Stopped` returns.
- **BUF-RAISE:**
  - every refusal of the list is raised with `Context::Operation` while the guard is held;
  - `advance_epoch` raises its refusal under both mutexes;
  - `reserve_frame`'s `Invalid` and every `writeback()` refusal of the new diagnostics and seams are raised;
  - the constructors' refusals are returned unraised, as card A-3c-B Work 3.7 says.
- **No new wait:** there is no new condition variable or wait.
- **Reports:** `image_record` and `image_list_info` are not checked against the mark, as Work 4.3 says, and their errors are raised.
- **Broadcast:** like the existing G5 refusal in `advance_epoch`, the list's refusal marks without a broadcast of its own. That matches card A-3c-B's pattern for a site that holds the gate.

## 4. Mutation evidence (GATE-PROMPT step 4; FAST-TRACK §3.2, tier R)

**Method.**
- Every mutant runs on its own fresh `git archive 5e7f0550 nucleus/v3 nucleus/v2 | tar -x -m` extract, with a copy of one pristine target from which nucleus-store's artifacts are deleted.
- Only the named binaries run. The runner (`~/.cache/nv3-review/gate-A-3c-C/tools/mutrun.py`, with specs `spec_card.py`, `spec_sweep.py`, `spec_regress.py`, `spec_regress2.py` and `spec_own_census.py`) applies each edit only where its anchor occurs exactly once.
- The worktree was never touched; its `git status` is empty.
- Harness kills are judged by a gate-only census probe appended in the extract. The probe calls the harness's `census` with the test's own `Bounds` and body, and counts every failing execution by class.

### 4.1 The card's ten mutants, and its card evidence

| # | Mutant | Kill (2 of 2 runs) |
|---|---|---|
| 1 | RESERVE-NOT-EXCLUDED (the reserve's take skipped: every frame `Free`) | `reserve_split`, `ck_unit.rs:125`: `(18, 18, 0, 0, 0, 0)` against `(18, 15, 3, 0, 0, 0)` |
| 2 | RESERVE-AT-FRONT-UNREPORTED (`reserve_frames()` answers `0..R`) | `reserve_split`, `:110`: `0..3` against `15..18` |
| 3 | LIST-DUPLICATE-ALLOWED | `image_list_rules`, `:298`: "a second record for Lpid(5) answered Ok(())" |
| 4 | LIST-OVERFLOW-ALLOWED | `image_list_rules`, `:337`: 19 records against 18 after the refused `F + 1`th |
| 5 | ADVANCE-EPOCH-OVER-RECORDS | `flip_refuses_open_list`, `:393`: "answered Ok(3), not Internal" |
| 6 | FLIP-NO-LIST | `image_list_rules`, `:270`: `image: None` after `s1_flip` |
| 7 | MAP-KEY-AS-LPID | `image_list_rules`, `:280`: `map(0, 5)` refused as a second `Lpid(5)` |
| 8 | KEPT-NO-UNHELD (both `cleaned_victim_left` calls dropped) | `kept_write_wakes_waiter`: `Deadlock` 2 of 2; census **1000 of 1000 executions `Deadlock` (violation 0, step limit 0, panic 0), on both runs**; the unmutated census has 0 failing executions |
| 9 | RECORD-BYTES-STALE (24) | `image_record_bytes_bound`, `:408`: "Record is 32 bytes, the index share 16" |
| 10 | LIST-ALLOC-LAZY (no record storage at open; `append` grows through the seam) | `list_reserved_at_open`, `:429`: `OutOfMemory` (53200) at the first append |
| ev. | MAPPIN-KEPT (row A-3c's, card evidence) | `t_pool_floor_scattered`, `wb_floor.rs:157`: the setup's free count is 27, not 89 (NIT in §5: not where the card says) |

The controls pass: the whole of `ck_unit`, `kept_write_wakes_waiter`, and the census probe on the unmutated tip.

**`kept_write_wakes_waiter`'s controller** waits only on events a correct build sends:
- E's `Arrived(EvictWrite)`, with E alone;
- R's tell, sent after `pin_frame`, which takes no latch;
- W's first `UnpinParked` report;
- then the three `Done`s and W's second park.

R drops its pin only on the hook's second park report. A release that comes before R parks is kept by `Holds`.

### 4.2 The systematic sweep (card "The gate's systematic sweep")

The sweep covers `alloc.rs` (7 mutants), `imagelist.rs` (38), Work 1's `build` and the reserve diagnostics (17), and Work 5's `advance_epoch` (4): 66 mutants. The gate's own five are in §4.3. Each mutant ran against all nine binaries the card names, stopping at the first failing one: `ck_unit`, `wb_unit`, `wb_slots`, `wb_race`, `fs_unit`, `fs_race`, `wb_floor`, `fs_harness`, `wb_harness`.

**Result: 47 caught, 19 survive.**

**Caught,** each at a single-threaded `ck_unit` test, so every kill is deterministic:
- `image_key_hash`: SI01, SI02, SI03 (hash), SI43 (map key level);
- `image_list_rules`: SI05, SI06, SI08, SI09, SI10, SI12, SI13, SI14, SI16, SI22, SI32, SI33, SI39, SI40;
- `image_list_seams`: SA05, SI17–SI21, SI24, SI25, SI34, SI37, SI38, SB02, SG03;
- `flip_refuses_open_list`: SA03, SI26, SI27, SI28, SG04, SG05;
- `list_reserved_at_open`: SI42;
- `reserve_split`: SB01, SB05, SB08, SB09, SB12–SB16.

For 17 of these, the first failure the run reports is in one of the worker's two extra tests, `image_key_hash` and `image_list_seams`. The rows and kill lines are in `sweep-table.txt` in the gate's scratch directory.

**The 19 survivors, each shown equivalent or classed:**
- **Equivalent:** no build that keeps the card's other rules can tell them from the tip.
  - SI07 (`find`'s cycle refusal answers `Ok(None)`): no chain can be longer than the records, since each record has one link and the walk follows links from heads that `append` and `close` alone write.
  - SI15 (`append` links before it pushes): the state after a successful append is the same; the order matters only if the bound check is broken, which the worker's commit 2a2fcac5 says.
  - SI23 (`close` leaves the links): `append` writes a record's link before the record becomes reachable.
  - SI36 (`next_power_of_two(F)` heads): any power-of-two head count indexes correctly, and it uses less memory.
  - SB07 (the reserve's part of the stack reversed): the same frames `[N, F)` are set apart.
  - SB10, SB11 (the build's take refusals dropped): unreachable, since the stack holds `F > R` `Free` frames at construction.
- **Order only (NIT):** SB05b (`ordinary = F − R − 1`) and SB06 (the ordinary stack not reversed) set apart the same `[N, F)`, and change only which ordinary frame is popped first (`N − 1` instead of 0). No sentence of S-STORE fixes that order. The card's `[N−1, …, 0]` keeps A-3a's frame-0-first convention, which no write-back test reads.
- **Test-seam only (NIT):** SB03 (`R ≥ F` refused as `R > F`) and SB04 (the refusal dropped) are reachable only below the minimum, through `with_writeback_below_minimum_for_tests` with `F ≤ n + 2`; in production `F ≥ F_min > R_EPOCH`. Work 1's "`reserve ≥ frames` is `Invalid`" has no test.
- **BUF-CHECK's two checks (NIT):** SI30 and SI31 each drop one of `under`'s two mark checks. Either check alone answers every test. Telling them apart needs a mark made between the first check and the mutex, and the leaf rule leaves no hook there. The code has both checks.
- **At `u32::MAX` (NIT):** SG02 opens the list before the `u32::MAX` refusal. That changes only the list of a store the refusal then poisons, and no test reads the list after a refused flip.
- **The allocation seam (F1):**
  - SA01, SA02 (the flag's refusal dropped) and SA06 (the flag stored inverted) change nothing a correct build does, but they disarm LIST-ALLOC-LAZY's kill.
  - SA07 (records reserved `F − 1`) is a real allocation after open that no test sees.
  - SA04 (`boxed_slice`'s fallible reservation dropped) differs only when the allocator fails, which no test can provoke (NIT).

### 4.3 The gate's own mutants (riskiest logic)

| Mutant | Result |
|---|---|
| OWN1 LIST-CAPACITY-SHORT (records reserved `F − 1`) | **UNCAUGHT** by all nine binaries: finding, A-3c-C-F1 (2) |
| OWN2 RESERVE-AT-FRONT, consistent (`[0, R)` set apart and reported so) | caught, `reserve_split` `:110` |
| OWN3 KEPT-NO-UNHELD at E6 only (MapLeaf `Kept`) | survives `kept_write_wakes_waiter`; census 0 of 1000 failing, on both runs (NIT in §5) |
| OWN4 KEPT-NO-UNHELD at E5 only (page `Kept`) | caught; census **1000/1000** `Deadlock`, on both runs |
| OWN5 the refusal arm abandons over records | caught, `flip_refuses_open_list` `:393` |

### 4.4 Work 10's fixture updates: does any earlier kill weaken?

**Method.** Limit 3 allows only count changes, and the regression checks that the changed fixtures still kill what they killed. Each changed fixture's earlier mutants were re-run on the tip:
- card A-3c's and A-3c-B's gate edits, used where their anchors still occur once;
- three of them re-anchored, marked "re-anchored" below;
- A-4a's SW-W07.

| Fixture as changed | Mutant (card) | Result on the tip |
|---|---|---|
| `freeset_fixture`: pages 30–32 evicted as 33–35 are made; 6 fillers, and none in the boundary form | A-3c 11a FREESET-LOCK-IO (a) | caught; census **1000/1000** (violation: "A's first allocation took [5] under a cold MapLeaf") |
| | A-3c 11b FREESET-LOCK-IO (b) | caught; census **1000/1000** (violation, "[36]") |
| | A-3c 12 FREESET-LOCK-INVERT (re-anchored) | caught; census **1000/1000** (997 violation, 3 `Deadlock`; the tracker's "FreesetLocking while the thread holds the page table") |
| | control | both censuses 0 failing |
| `race_k_fixture`: MapLeafs `1..=41` | A-3c 17 WB-GATE-BLOCKING; 19 WB-GATE-WRITER-STARVE; 3 LOAD-KEPT-ACROSS-RESTART (re-anchored) | each caught by `t_pin_load_race_k` |
| | A-3c 37 RELOAD-BEFORE-FLIP | caught by `t_pin_load_race_k_reload` |
| `row_i_pool_bound_e4` (doc only) | A-3c 5 EVICT-SKIP-DIRTY; 4 POOL-GROW (re-anchored to this card's `sums`) | each caught (exhaustive) |
| `dirty_pin_end`: 13 reservations | the §4.1 pin's end counts no unheld event: `mark_written`'s path | `by_write = true` census **300/300** `Deadlock` |
| | the same, `mark_freed`'s path | `by_write = false` census **300/300** `Deadlock` |
| | control | both censuses 0 failing |
| `pin_every_frame`: 30 pages, MapLeafs `8..=10` | A-3c-B C07c WAIT-NO-MARK-UNPIN; C16b BROADCAST-SKIPS-UNHELD | each caught by `poison_wait_unpin` |
| | A-3c-B C17 BROADCAST-SKIPS-POISONED; C18 DROP-POISON-SILENT | each caught by `poison_mutex_waiters` |
| `race_fixture` (fs): MapLeafs `1..=41` | A-3c-B C06 FLIP-WAITER-UNWOKEN | survives `t_poison_wakeup_race_flip`, exactly as verdict A-3c-B recorded (0/1000, ruling E-1). On its judge `poison_wait_flip`, an 18-frame pool that now has 15 ordinary frames: census **1000/1000** `Deadlock`, as at A-3c-B; the unmutated census has 0 failing |
| `all_reserved`: 13 | A-3c-B C25 PASS-FLIP-AS-STARVED; C26 PASS-NO-GEN | each caught, `flip_pending_needs_own_pass` 3/3 |
| `latched_pin_restarts_for_flip` (the rebase) | A-4a SW-W07 | caught **1000/1000**; the unmutated test passes 1000/1000 |
| `t_replica_region`: loop over 15 frames | A-3c 10 REPLICA-SLOT-FREE | caught |

**Reading the "caught" rows.** A row that says "caught" without a census is a `check` failure: some execution fails. Their every-execution shares were the earlier gates' to establish, and their fixtures changed only in counts. The two fixtures whose structure changed, the freeset fixture and `dirty_pin_end`, and the rebase's test, are censused or run 1000 times above.

## 5. Notes (NIT lines; no follow-up and no re-gate)

- NIT (ruling 3): `kept_write_wakes_waiter` exceeds Limit 7's 60 s on this host's E-cores (91.8 s pinned) and under load (178.8 s in the rebase's run). On a quiet P-core it takes 35.7–43.8 s. Its 1000 executions are the harness's floor; a later card could make the per-execution fixture cheaper instead (38 reservations per execution).
- NIT (A-3c-F2 item 4, SF-C13): the card's test pins card A-3c's rule on E5's path: dropping E5's `cleaned_victim_left` alone (OWN4) deadlocks 1000 of 1000 executions. E6's path, a MapLeaf's `Kept`, is pinned by no test: OWN3 (E6's call dropped) passes 1000 of 1000, so verdict A-3c's SW-E16 still survives. By ruling (d) and SF-C13 the event is redundant for liveness (a `Kept` frame is pinned and becomes unheld at that pin's drop), so this is no defect. A MapLeaf variant would complete A-3c-F2 item 4.
- NIT (card evidence): the card says MAPPIN-KEPT fires `AcquireWaiting` at G's fourth acquisition. On this tip it fails `t_pool_floor_scattered` earlier, at the setup's free count (`wb_floor.rs:157`: 27, not 89), because the setup's MapLeafs cannot leave while their §4.1 pins stay. Verdict 380b0b3e's row 6 recorded the same. It is still a deterministic kill (the worker's ESCALATE 5).
- NIT (Work 10, `freeset_fixture`): the card's "5 fewer" fillers is wrong arithmetic. At 41 ordinary frames the creation loop itself runs the clock, which takes pages 1–3, the ones B evicts. The worker instead evicts pages 30–32 as pages 33–35 are made, and uses 6 fillers. That keeps every role, keeps `next_lpid` 36 and keeps the "pool is full" check, and the regression in §4 shows the fixture's kills are intact. One comment miscounts: "LPIDs 1..32 and their 8 MapLeafs" lie under MapLeafs 0..=8, which is nine.
- NIT (Work 10, `entry_roundtrip`): this site is not in the card's list. It drops one page (12 → 11, MapLeafs 0..=3 → 0..=2), the least that fits 15 ordinary frames, rather than `R` = 3. LPIDs 1, 4 and 8 keep their first-under-a-MapLeaf roles, and the change is in RESULT item 6. It is within the rule's purpose.
- NIT (judgment calls the worker reported):
  - `Pool::build` takes the reserve from the state it is given, because an eighth parameter fails clippy and Limit 6 gives no `allow`.
  - The seam's flag is the facade's `AtomicU64` (0/1), because the facade has no `AtomicBool`.
  - `Pool::reserve_frame` is `pub`, not crate-private.
  - `ListProbe` is a type in every build, with its constructor under `test-hooks`, and it also exposes `register`/`deregister`. Both of these avoid dead code under `-D warnings`.
  - The u32 fit of `R` is checked in `Pool::build`, after the write-back state is made; it is unreachable, since `R_EPOCH < F` always.

  None changes behaviour the card specifies.
- NIT (docs): in `buf/mod.rs`, the "Card A-3c-C:" paragraph indents its continuation lines by two spaces although it is not a list item.

## 6. Follow-ups

**A-3c-C-F1 (for the next card in `buf/imagelist.rs` and `buf/sizing.rs`, A-3c-C-B or a small card before it; it must land before any open sizes memory from `o_frame`).**

**(1) `IMAGE_RECORD_BYTES` = 48 is not the upper bound it claims.**
- The constant's doc says "an upper bound, on every target, of one image-record list record and its share of the list's index", and `image_record_bytes_bound` claims to pin it.
- It bounds a 32-byte `Record` plus two 8-byte `Option<u32>`. But the index the card pins (Work 4.2) has `next_power_of_two(2F)` bucket heads and `F` links, which is 3 to 5 entries a record.
- So the list costs 56–72 bytes a frame on x86_64:

  | `F` | Bytes a frame |
  |---|---|
  | 18 | 69.3 |
  | 94 | 62.1 |
  | 1024 | 56.0 |
  | 1025 | 72.0 |
  | 5,876 (R-1-memory's embedded default) | 62.3 |
  | 916,400 (R-1-memory's server default) | 58.3 |

- At the server default that is about 9 MiB more than `48 × F`.
- The build's reported `o_frame` (R-1-memory §4.1, §8) therefore understates the list by 8–24 bytes a frame.
- Nothing sizes memory from `o_frame` yet (the open takes `F`, not `B`), so no store is wrong today; R-1's budgeted open would be.
- **The fix:** either bound the constant by the real worst case, with a test that derives the share from the index's actual lengths, or narrow the index (for example `next_power_of_two(F)` heads), whichever the card author chooses. The doc should also say where the register's `threads + 1` entries are counted (`R_fixed`, not `o_frame`).

**(2) Growth after open is invisible, and the seam's own refusal is unpinned.**
- **A short reservation passes every binary.** With the records vector reserved one short of `F` (sweep SA07, own OWN1), every binary passes. `append`'s bound is `next.len()`, and `Vec::push` reallocates for the `F`-th record through the global allocator, which the seam never sees. `list_reserved_at_open` appends only 3 records.
- **The seam's refusal is pinned by no test.** Dropping the flag's refusal in `reserve_exact` or `boxed_slice` (SA01, SA02), or storing the flag inverted (SA06), changes nothing a correct build does. But each disarms LIST-ALLOC-LAZY's kill, and with it the judge S-STORE §15 gives IMAGE-LIST-GROWS through this seam at A-3c-C-D.
- **The fix:**
  - make any growth of the list visible: for example, `append` refuses with `Internal` when `records.len() == records.capacity()`, or routes such growth through the seam;
  - have `list_reserved_at_open` append `F` records with the flag set;
  - add a seam self-test: with the flag set, a call through the seam is 53200.

## 7. Anomalies

- **Work 0 (a) under the rebase.** The card's literal STOP condition is met on the rebased tip: draft 7.26 changed §5.2, §5.6 "Reserve" and §15 S1. Ruling 1 clears it on content. A card whose STOP rule names sections should say what a rebase onto a later draft owes.
- **The worker's five ESCALATEs were handled as judgment calls, and none blocks:**
  - (1) Acceptance line 5 does not reproduce against the card's current text;
  - (2) and (3) are the `AtomicBool` and the eighth parameter;
  - (4) is the freeset arithmetic;
  - (5) is MAPPIN-KEPT's kill site.
- **Mutant concurrency.** The gate ran 8 mutants at once twice, over FAST-TRACK's 6: from 15:46 to 15:52 (two census re-runs beside the sweep's 6) and from 15:54 to 15:58 (two regression runs beside the sweep's 6).
  - The census re-runs completed and are kept. They are seeded censuses, so concurrency changes their speed, not their result.
  - The regression runner was stopped and re-run after the sweep. No result was taken from the stopped runs.
- **Load.** The host's load average reached 30–41 during the mutant runs. Every result above is deterministic: single-threaded tests, exhaustive explorations, or seeded explorations, censused where a kill must hold in every execution. The fresh gate ran before that load.
- Attempt 1 was killed at 60 minutes by a whole-crate run under load (worker anomaly). Attempt 2 completed. The runner's `packed-refs.lock: Read-only file system` lines are the shared repository's auto-maintenance inside the runner's container; every commit landed.
