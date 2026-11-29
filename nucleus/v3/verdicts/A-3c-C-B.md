Card: A-3c-C-B
Class: impl
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (max)
Gate-session: claude-code session 14ce3a0e-1b05-4677-ab5c-e6c908370789 (T3 Code review sub-agent, the P gate of record for A-3c-C-B, tier R, effort max; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, its ORCHESTRATOR AMENDMENT r2 (A1-A7), nor the two GLM 5.4 runner attempts that end at 6d63907a, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 6d63907a0a464e198fa327d401e6c9846b3be57f
Mutants: card rows 1-18 and 6a (21 forms, rows 2 and 7 in two readings), each on its own fresh extract, all caught at the test each names (the ck_race forms 2/2): DRAW-NO-RECHECK -> reserve_draw_stale; DRAW-TAKES-COPY (a, b), CLAIM-NOT-OLDEST, INSTALL-OVER-COPY (a, b) -> reserve_table; CLAIM-NO-RECHECK -> claim_stale_candidate; CLAIM-RECORD-AFTER-RELEASE, CLAIM-NOT-REGISTERED, CLAIM-UNLINK-BEFORE-RECORD -> claim_record_under_latch; DATA-PHASE-NO-ADOPT, DATA-PHASE-PICKS-CLEAN -> data_phase_writes_and_adopts; DATA-PHASE-ADOPTS-COPY, DATA-PHASE-SKIPS-COPIES, DATA-PHASE-WRITES-MAP-COPY -> data_phase_copies; COPY-PREDICATE-CLEAN-LPID -> copy_predicate_table; PREV-EPOCH-NO-RECORD -> evict_prev_epoch and prev_epoch_mapleaf; PREV-EPOCH-NOT-REGISTERED, PREV-EPOCH-RECORD-EPOCH-E -> evict_prev_epoch; PREV-EPOCH-RECORD-AFTER-RELEASE -> prev_epoch_record_under_latch; PREV-EPOCH-OLDER-RECORDED -> prev_epoch_older | Work 9.10 regression: A-3c-B rows 24-26 (FLIP-EARLY-RETURN, PASS-FLIP-AS-STARVED, PASS-NO-GEN) -> flip_pending_needs_own_pass 3/3 each | own: OWN1, OWN2, OWN3 UNCAUGHT by every card binary that reaches them; each caught by the gate's model-checker probes (OWN1 look 17, OWN2 look 12, OWN3 random look 17 and PCT look 0) -> A-3c-C-B-F2 | sweep 144 over reserve.rs (73), step2.rs (48), needs_epoch_copy (8), E2' (10), the register's guard (5): 77 caught, all at ck_unit; 67 survive: 29 equivalent, 6 judged later by named mutants of A-3c-C-D/E (RESERVE-DRAW-BLOCKS, EXHAUST-BLOCKING-CLAIM, STEP2-NO-WAIT), 7 unobserved hooks (NIT-6), 9 mark-check halves (NIT-7), 11 -> A-3c-C-B-F1, 5 -> A-3c-C-B-F2 | R-1 probe: tip 0 failing of 6,000 executions and of a 2,000-execution census; the K10 swap, the K6 form and the list-first control fail
Followups: A-3c-C-B-F1, A-3c-C-B-F2, A-3c-C-B-F3

## Verdict in brief

**REWORK** on `6d63907a0a464e198fa327d401e6c9846b3be57f`, for one defect, **RW-1**: Work 9.10's edit of `fs_race.rs` case (a) adds an assertion that fails on a correct build. `flip_pending_needs_own_pass` failed 4 of 1,582 runs of the tip's build on this host, every time at `fs_race.rs:647`. The base's version of the test passed 1,500 of 1,500 under the same load. The fix is a few lines of test code (section 6).

The engine code is sound. The card builds what it says, against S-STORE draft 7.27 and R-1-memory draft 3:
- the epoch-copy reserve: its table, draw, claim, install and release (§5.6 "Reserve", R-1-memory §4.3);
- S3's first touch, through `needs_epoch_copy`, which gives the same answer as `cmap::touch_check` in every branch (§5.6 "When it copies", §15 S1/S3);
- §5.2's previous-epoch write, replacing `PrevEpoch`;
- step 2's data phase, D0–D2 (§13 step 2).

The evidence:
- The scaffold's fresh gate passes (`GATE EXIT=0`).
- All 21 forms of the card's 19 mutant rows are caught at the tests the rows name, each on its own fresh extract.
- Under A-4c0's model checker, the gate's probes found no window in which the claim leaves page 1's epoch-`k` content in neither a findable copy nor a record (0 failing of 6,000 executions, plus a 2,000-execution census). The same holds for the register's lifetime (0 failing of 8,000). Every mutant form put under the probes fails, and so does the list-first control.
- The systematic sweep ran 144 mutants: 77 caught, all at single-threaded `ck_unit` tests, and 67 survive. Of the survivors, 29 are equivalent, 6 are covered by named mutants of A-3c-C-D or A-3c-C-E, 16 are NITs (unobserved hooks and mark-check halves), and 16 are test gaps (F1, F2). The gate's three own mutants survive every card binary, and each fails the gate's model-checker probes (F2).
- The three mutants that judge the test Work 9.10 changed are still caught, 3 of 3 runs each.

The rulings the brief asks for:
- **Ruling 1.** J2 is within the card; the card text misattributes the guard (NIT-2). Work 9.10 (c) follows rules (i) and (ii). The (a)/(b) timing change goes beyond the letter of (i)/(ii) but is sound: it restores the test's own premise, a flip still pending, and weakens no assertion. One assertion it adds is RW-1.
- **Ruling 2.** The r2 protocol holds in code (K6 `Claiming`, K10 append first, then `Taken` and the index entry removed). The model checker confirms it. The card's tests catch the K6 form and the whole-K10 swap. They do not catch three finer orders, two inside K10 and one in Work 5a, which only a concurrent observer can see (A-3c-C-B-F2).
- **Ruling 3.** §5.2, §5.6, §13 step 2's data phase, I-FREE-SAFE, I-TWO-GEN and fail-stop all conform at every new raise site and wait. The test gaps are follow-ups (F1, F2).
- **Ruling 4.** A-3c-C-F1 is not made worse in kind for the list. Neither part of it is testable yet. This card adds one more structure the memory account omits, the reserve's own table (A-3c-C-B-F3, to ride on A-3c-C-F1).

## 1. The gate run (GATE-PROMPT step 1; FAST-TRACK §3.2)

**The extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id is `d44fdff1ec1a226e4f9e7b4097eae33b7f986485`, which merges C-2-SPEC-2 (`docs/C-2-binder.md` and its verdict only) over the card's base `17f5ee92`. Neither extract failed. `git merge-tree --write-tree` of the scaffold and the tip is clean (no conflicts). TMPDIR was `/var/tmp/gate-A-3c-C-B-tmp`, since `/tmp` is a tmpfs that other gates share. `$fg` was removed afterwards.

**The command.** The script ran on the full tip id, at once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-B`, seeded by `cp -a` from `gate-A-3c-C`'s target. Registry crates are reused from the seed; every workspace crate rebuilt, because the fresh checkout is newer. It ran from 01:45:14 to 02:06:27 at a host load of about 24–28.

**The output.** stdout, verbatim except for the test lines between; stderr was empty:
```
fresh-gate: commit 6d63907a0a464e198fa327d401e6c9846b3be57f
fresh-gate: base d44fdff1ec1a226e4f9e7b4097eae33b7f986485
fresh-gate: checks passed (5098 files hashed in 5.88 s)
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
There were 85 `test result:` lines, all `ok`. No known load row or zombie row appeared, and nothing was re-run. This one run passed `flip_pending_needs_own_pass`; RW-1 is intermittent (section 6).

## 2. Scope and Acceptance (GATE-PROMPT step 2)

- `git diff nucleus/v3-scaffold...HEAD --stat` lists 15 files, all inside Touch only:
  - `src/buf/{acquire,evict,imagelist,mod,pool,reserve,step2,wb}.rs` and `src/lib.rs`;
  - `tests/{ck_race,ck_unit,fs_race,wb_unit}.rs` and `tests/wb_support/{ckpt,mod}.rs`.

  No protected path is touched.
- Acceptance 5 (the greps) and 6 (scope, `lib.rs` `//!`-only, a clean tree) were re-run on a fresh `git clone --no-local` of the tip, never the worktree: both exit 0, merge-base `17f5ee92`. Lines 1–4 and 7 are covered by the fresh gate.
- Code rules (PLAN §6.1): no `unsafe`; no non-test `unwrap`, `expect` or `panic`; docs on every pub item. Clippy with `-D warnings` passed inside the fresh gate.
- Limit 1: the edits to earlier cards' files are where Work names them (RESULT item 5).
- Limit 4 holds for the new tests, with one exception in a helper (NIT-3).

## 3. Rulings

### Ruling 1: J2 (`InFlight` built here) and Work 9.10's timing change

**J2 is within the card; no assertion is weakened.**
- A-3c-C's card specified `register(f)` and `deregister(f)` only (its Work 4.3). Its Work 6 is the note "(Not this card's: §5.2's previous-epoch write is A-3c-C-B's Work …)".
- So this card's J2 "`register`/`deregister` (`InFlight`)" and K7's "an `InFlight` guard, as A-3c-C Work 6" misattribute the guard (NIT-2). The guard was never A-3c-C's.
- K7 and Work 5a specify it completely: "an `InFlight` guard whose drop deregisters, so every path deregisters". D1 needs "the list's in-flight register holds `f`". Limit 1 allows `imagelist.rs` edits where Work names them.
- The worker added:
  - `State::leave`, a refactor of `deregister`'s body;
  - `deregister_release`, an `Entry::Report` leave, unchecked against the mark, which is A-3c-B Work 5's rule for releases;
  - `in_flight(f)`, a report;
  - the `InFlight` guard, `register` plus a `Drop`.

  Nothing existing changed meaning.
- The sweep backs this. Dropping the guard's deregister (SI01) is caught. Making the release check the mark (SI02) is equivalent outside a marked store.
- Work 0 (b) asked for an ESCALATE before code on a missing item. Building it instead, and reporting it, is accepted here: the item's behaviour is fully stated by the card, and it is in scope.

**Work 9.10, case (c), follows rules (i) and (ii) exactly.**
- V is now written rather than passed over, so T takes V's frame, not `PoolStarved`: rule (i).
- V's entry set would meet the touch check: rule (ii)'s pre-touch of MapLeaf 0 through `s3_first_touch`, after the flip.
- The pause at `EvictWrite` is what places the pre-touch after the flip and before T's entry set. No other placement exists in a race test.

**Cases (a) and (b): the timing change is sound, but not the letter of (i)/(ii).**
- The base's controller let go of the gate before T's second look. That raced the flip against T. When the flip ran first, T now writes V (§5.2), and V's entry set meets the stand-in's touch check (`Invalid`, a poison), which is Work 5a's stated limit. With the pre-touch, T takes V, not C.
- Holding the gate until T's second look is over keeps the flip pending, which is the test's own stated premise ("T has passed V over for the pending flip"). It turns a race into the order the test describes.
- Every assertion is kept. (a) adds `after == Done(T)`. (b)'s loop now stops at the first restart, which leaves `restarts == 0`'s verdict unchanged. No path can now hang the controller: `seen` matches only reported events, and a released pause never blocks again.
- The three mutants that judge this test (A-3c-B rows 24–26, in the A-3c-B gate's encodings) are each caught on 3 of 3 runs on the tip, at the same assertions the A-3c-B verdict named, at shifted lines:
  - FLIP-EARLY-RETURN at `fs_race.rs:643`;
  - PASS-FLIP-AS-STARVED at `:797`;
  - PASS-NO-GEN at `:721`.
- This is a card gap: Work 9.10 had no rule for a test whose race order the new write makes observable. It is ruled acceptable.
- The one defect is in the assertion (a) adds, whose bound counts events no code bounds (RW-1).

### Ruling 2: the r2 claim protocol in code

**By reading.** `reserve.rs` K6 sets `Claiming { key, content_epoch, seq }`, unlinks the slot from the copies' list, and leaves it in the index. K10 runs in this order:
1. `list.append(key, Ref { slot: s, epoch: content_epoch, crc })`;
2. under the reserve's mutex, the slot is checked to be the claim's `Claiming` slot, then becomes `Taken` and leaves the index;
3. `ImageAppended` fires;
4. the `InFlight` guard drops;
5. `ClaimRecorded` fires.

The latch is held from K4 to the caller's install. Between K6 and K10's removal the key is findable (`find` matches `Copy` or `Claiming`). After the removal the record is in the list.

The two mutexes order it for any observer that looks at the reserve and then at the list, as §13 step 2's re-check does. The claim's list unlock precedes its reserve lock in program order. So an observer that finds no entry took the reserve mutex after the removal, and its next look at the list follows the append. D2 keeps the same order: it appends and then detaches. The reserve's mutex is a leaf: under it only the table's arrays and `poison.class()` are touched, and no hook fires (every lock site was read).

**The model checker** (A-4c0's harness, Shuttle). The gate's probe is `tools/probe_claim.rs`, added to a fresh extract as `tests/gate_probe_claim.rs` and never committed.
- C, page 6's first touch with the reserve full of copies of pages 1–5, claims page 1's copy.
- Beside it, O makes 48 looks, each `reserve_find(Lpid(1))` and then `image_record(Lpid(1))`.
- A look that finds neither fails the execution.

| Run | Random, 3,000 (seed `0xA3CCB001`) | PCT depth 3, 3,000 (seed `0xA3CCB002`) | Census, failing of 1,000 random / 1,000 PCT |
|---|---|---|---|
| P0, the tip | pass | pass | 0 / 0 |
| P1, K10's two steps swapped (removal, then append) | fails, look 17 | fails, look 0 | 246 / 12 |
| P2, CLAIM-UNLINK-BEFORE-RECORD, the card's K6 form | fails, look 13 | fails, look 0 | 999 / 92 |
| P3, control: the tip, O looking at the list first | fails, look 14 | fails, look 3 | not run |

P3 shows the exploration reaches the window between the append and the removal, so P0's pass is not vacuous. P1's and P2's kills are above the harness's 5% sampled-kill share under random exploration.

**What the card's tests see.**
- CLAIM-UNLINK-BEFORE-RECORD, card row 6a, is caught by `claim_record_under_latch`.
- Sweep SR60, K10's whole block swapped, is caught by `reserve_table`. In the sequence Draw, Install(1), Claim, Install(1), Claim, the refused claim's slot is `Taken`, not `Claiming`. The worker's model encodes K6-before-K10 for a refusal.
- Three finer orders survive every card binary, because no hook lies between the steps they reorder:
  - OWN3: K10's index removal alone moved before the append;
  - OWN1: the claim's guard dropped before its append;
  - OWN2: the previous-epoch write's guard dropped before its append.
- OWN3 fails the gate's first probe (random look 17, PCT look 0). The gate's second probe (`tools/probe_register.rs`) watches "the register holds the frame until its record is listed" for a claim and for a previous-epoch eviction:
  - the tip passes 2,000 random and 2,000 PCT executions of each;
  - OWN1 fails at look 17;
  - OWN2 fails at look 12.
- A-3c-C-D's planned claim variant fixes every order by OS-thread pauses at `ClaimWritten`. So it cannot see these orders either (its Work 21: "no harness, PCT or DFS run applies").
- That is follow-up F2. The code is right today.

### Ruling 3: correctness against S-STORE 7.27

- **§5.6 "Reserve".**
  - DR1–DR4: the mark is checked first. The try is made with the reserve's mutex not held. A grant fires `ReserveLatched`, then the slot is re-checked `Free` and made `Taken` in one hold, with the after-check (A-3c-B Work 5). A stale grant is released with `ReserveUnlatched`. Nothing blocks.
  - K1–K11: the oldest copy is chosen with `seq > last`; the try never blocks. The re-check compares key and seq. K6–K10 run as in ruling 2. K8 rewrites the header at the copy's content epoch and seals it (OP-B1), allocates a fresh slot (§4.4), and checks the mark immediately before `write_at` (§9.2 item 5). No map latch is taken, and nothing in K7–K10 draws or claims (claim depth 1, R-1-memory §4.3).
  - `install` refuses a key the index holds (`Copy` or `Claiming`) under the mutex before the latch is released.
  - `release_unused` and a dropped frame both go `Detached` (mutex), then the latch is released, then `ReserveUnlatched`, then `Free` ("No thread returns a frame to the reserve while it holds the frame's latch").
  - `reserve_acquire` loops the draw and the claim with no yield.
- **§5.2 (E2′).**
  - `ce == e − 1` with the list open for `ce`: registered, then E3 at `ce`, E4, `EvictWritten` and the fault seam, `VictimWritten`, then `append(key, Ref { s, ce, crc })` under the victim's latch, then `ImageAppended`, the guard dropped, and E5/E6 unchanged. `supersede(old, e)` keeps `old`, since its epoch is at most `ce` and below `e`.
  - `ce == e − 1` with no list open: `Internal`, raised.
  - `ce < e − 1`: written with no record, which is 7.26's sentence (SF-C12 as adopted).
- **§13 step 2's data phase.**
  - D1 picks holding nothing and pins. It passes over a frame whose write is in flight. It latches blocking, holding only the pin ("waits on a latched frame holding no latch"). It decides both write and adopt under the latch, writes and appends before the release, and only then takes the MapLeaf's latch, in `set_entry_locked` (§5.3).
  - D2 latches each reserve frame blocking, holding nothing else. It writes, appends and detaches only an LPID copy with content epoch at most `k`, and adopts nothing. It leaves map copies, `Free`, `Claiming`, `Taken` and `Detached` slots alone.
  - D1 runs before D2, per OP-B2's argument. A first touch that holds a page's latch completes its install before D1 passes that frame.
  - `step2_data` broadcasts on a marked failure (`after_nothing`).
- **I-FREE-SAFE and I-TWO-GEN.**
  - Every new write goes to a slot from `slots().alloc`, which is free in every protected image (pending slots excluded).
  - Every home superseded on these paths has an epoch below `e`, so `supersede` keeps it, and step 6 alone frees it.
  - A record's slot is never freed here. The adoption is withheld for a page the list already records, which is the §13 step 2 clause against treating an earlier write's slot as current-only.
- **Fail-stop.** Every new error is raised before the latch, pin or mutex it occurs under is released:
  - `raise` with `Context::Operation` for I/O, allocation and refusals;
  - `raise_own` for XX000;
  - `under` raises inside the list's mutex;
  - the slot allocator raises inside its own;
  - `Pool::epoch` raises through `gate_lock`.

  The two new waits, D1's `latch_exclusive` and D2's `exclusive(pool, on_queued)`, check the mark after the grant. No hook fires while panicking (`fire` returns on `thread_panicking`).

The sweep's surviving mark-check halves are NIT-7.

### Ruling 4: A-3c-C-F1

**(1) The record-size constant.**
- This card does not touch `sizing.rs` or the list's per-record structures, so the list's under-count is unchanged.
- It adds one more structure that no account counts: the reserve's table. The table is `R_EPOCH` slots of an `RSlot` (56 bytes) plus `next_power_of_two(2R)` bucket heads of 8 bytes.
- That is 74–82 bytes per reserve frame. At R-1-memory's defaults it comes to 14,512 bytes (embedded, `R` 186) and 2,128,128 bytes (server, `R` 28,640). Sizes were measured with the same type definitions compiled standalone.
- It is in neither `o_frame` (R-1-memory §4.1: a frame's header, table entry and list record) nor `R_fixed`'s list (§5.1).
- Nothing sizes memory from these figures yet, so no store is wrong today. Follow-up F3.

**(2) Growth after open.**
- Unchanged. `append` still bounds by `next.len()`, and a short reservation would still regrow through the global allocator, unseen by the seam.
- The card now gives real producers that could fill the list. D1 can write up to `N` frames and D2 up to `R` copies, so `F` records are reachable without the probe.
- The gap still needs F1's own fix (growth made visible) before a test can see it.
- No test sets `ckpt_fixture`'s `fail_alloc`.

## 4. Mutation evidence

### 4.1 The card's mutants

Each row ran on a fresh `git archive | tar -x -m` extract with `nucleus/v2` beside it, a copy of a pristine target with `nucleus-store`'s artifacts deleted, and only the named binaries, at most 6 at once. Rows 2 and 7 admit two readings, and both forms ran.

| # | Mutant | Form | Result |
|---|---|---|---|
| 1 | DRAW-NO-RECHECK | DR3's `still_free` forced true | caught: `reserve_draw_stale`, 2/2 (slot 0 is page 2's copy) |
| 2 | DRAW-TAKES-COPY | (a) DR2 accepts a `Copy`; (b) DR2 and DR3 do | caught: `reserve_table` ((a) the draw tried `[15, 16]`; (b) it took frame 0) |
| 3 | CLAIM-NOT-OLDEST | K2 walks from `newest` | caught: `reserve_table` |
| 4 | CLAIM-NO-RECHECK | K5's `still_copy` forced true | caught: `claim_stale_candidate`, 2/2 (K8's header check, `Internal`) |
| 5 | CLAIM-RECORD-AFTER-RELEASE | `reserve_unlatch` after K9, append, re-take with a try | caught: `claim_record_under_latch` (trace) |
| 6 | CLAIM-NOT-REGISTERED | K7 removed | caught: `claim_record_under_latch` (`in_flight` 0) |
| 6a | CLAIM-UNLINK-BEFORE-RECORD | K6 as before r2 (`Taken`, unlinked, unindexed); K10 appends only | caught: `claim_record_under_latch` (`reserve_find` `None` at `ClaimWritten`) |
| 7 | INSTALL-OVER-COPY | (a) the old copy dropped from the table; (b) no refusal | caught: `reserve_table` (both) |
| 8 | DATA-PHASE-NO-ADOPT | D1's adopt block removed | caught: `data_phase_writes_and_adopts` (`adopted` 0) |
| 9 | DATA-PHASE-ADOPTS-COPY | D2 sets the entry to the copy's slot | caught: `data_phase_copies` (page 1's entry) |
| 10 | DATA-PHASE-SKIPS-COPIES | D2's loop removed | caught: `data_phase_copies` (`copies_written` 0) |
| 11 | DATA-PHASE-WRITES-MAP-COPY | D2 also writes a MapLeaf's copy | caught: `data_phase_copies` (`copies_written` 3) |
| 12 | DATA-PHASE-PICKS-CLEAN | D1's dirty test removed | caught: `data_phase_writes_and_adopts` (`written` 4) |
| 13 | COPY-PREDICATE-CLEAN-LPID | the LPID branch answers `true` | caught: `copy_predicate_table` |
| 14 | PREV-EPOCH-NO-RECORD | the append removed | caught: `evict_prev_epoch` and `prev_epoch_mapleaf` |
| 15 | PREV-EPOCH-NOT-REGISTERED | the register replaced by `Some(())` | caught: `evict_prev_epoch` (`(0, 0)` at the hook) |
| 16 | PREV-EPOCH-RECORD-AFTER-RELEASE | the append after E5's `remove_from_table` and E6's second `try_victim` | caught: `prev_epoch_record_under_latch` |
| 17 | PREV-EPOCH-RECORD-EPOCH-E | the record at `e` | caught: `evict_prev_epoch` (epoch 2) |
| 18 | PREV-EPOCH-OLDER-RECORDED | `ce < e` takes the previous-epoch write (list open for `e − 1`) | caught: `prev_epoch_older` (records 1) |

### 4.2 The gate's own mutants

| Mutant | Aim | Every card binary | The gate's probe |
|---|---|---|---|
| OWN1 | the claim drops its guard after `ClaimWritten`, before the append | UNCAUGHT (all ten binaries) | caught: probe 2, look 17 |
| OWN2 | the previous-epoch write drops its guard after `VictimWritten`, before the append | UNCAUGHT (all ten binaries) | caught: probe 2's victim scenario, look 12 |
| OWN3 | K10's index removal alone before the append (the slot stays `Claiming` until after it) | UNCAUGHT (`ck_unit`, `ck_race` ×2, `fs_race` ×2: the binaries that reach the claim) | caught: probe 1, random look 17 and PCT look 0 |

All three reorder steps within one latch hold, with no hook between them. The register's lifetime is what A-3c-C-C's drain (M0) relies on to wait for every write still in flight, and the index order is R-1's. Follow-up F2.

### 4.3 The systematic sweep

**Scope.** The sweep covered `reserve.rs`, `step2.rs`, `needs_epoch_copy`, Work 5a's E2′ and the register's guard in `imagelist.rs` (category (6)). It used the card's categories (1)–(7). Each mutant ran on its own extract and target, and the run stopped at the first binary that failed. Exact duplicates of card rows were not repeated.

**Reachability.** The first 17 recorded mutants ran on all ten binaries: `ck_unit`, `ck_race` ×2, `wb_unit`, `fs_race` ×2, `wb_race` ×2, `fs_unit`, `wb_slots`, `wb_floor`, `wb_harness`, `fs_harness`.
- After those, the `reserve.rs`, `step2.rs` and `needs_epoch_copy` mutants ran on `ck_unit`, `ck_race` ×2 and `fs_race` ×2 only.
- No engine code outside those two files calls the reserve's entry points, the data phase or `needs_epoch_copy` (grep of `src/`). Of the tests, only `ck_unit`, `ck_race` and `fs_race` call them (`fs_race` through `s3_first_touch` in case (c)). No mutant changes a type.
- So the other seven binaries cannot execute those mutants, and their result is the pristine one.
- The E2′ and guard mutants (SE, SI) kept all ten binaries.

**Caught: 77**, every one at `ck_unit`, single-threaded, by the test that caught it:

| Test | Mutants |
|---|---|
| `data_phase_copies` | SI04 in_flight answers true; SP07 LPID answers false; SR19 install: success keeps the detach half (not forgotten); SR27 reserve_lpid_copy: never a copy; SR30 install: next_seq does not advance; SS06 D2: indexes 0..R-1; SS07 D2: indexes 1..R; SS09 D1: Resident test negated; SS17 D1: ce <= k -> ce < k; SS18 D1: the content-epoch test dropped; SS24 D1: adopt before the append (swap); SS29 D1: Step2Picked dropped; SS30 D1: Step2Write dropped; SS31 D1: Adopting dropped; SS32 D1: ImageAppended dropped; SS34 D2: ce <= k -> ce < k; SS39 D2: the append dropped; SS40 D2: the detach dropped; SS41 D2: the return to Free dropped; SS44 D2: Step2CopyWrite dropped; SS45 D2: ImageAppended dropped; SS46 D2: ReserveLatched dropped; SS48 D2: a passed frame's release fires nothing |
| `claim_record_under_latch` | SI01 InFlight: drop does not deregister; SI05 leave: == Some(f) -> != Some(f); SP01 ce == e -> ce <= e; SR02 find: k == key -> k != key; SR03 find: a Claiming slot is not found (Copy only); SR04 find: the hit's early return dropped; SR06 index_remove: j == i -> j != i; SR21 reserve_unlatch: ReserveUnlatched dropped; SR28 install: not indexed; SR33 DR2: indexes 0..R-1; SR34 DR2: indexes 1..R; SR52 K3: ClaimCandidate dropped; SR53 K5: ReserveLatched dropped; SR54 K5: ClaimLatched dropped; SR59 K9: ClaimWritten dropped; SR63 K10: the slot is left Claiming (not Taken); SR66 K10: deregister after ClaimRecorded; SR67 K10: ImageAppended dropped; SR68 K10: ClaimRecorded dropped; SR69 K8: ClaimWrite dropped; SR71 K7: registered only after the write (between K9 and K10) |
| `reserve_table` | SR10 unlink: oldest not moved when the oldest goes; SR11 unlink: newest not moved when the newest goes; SR15 DetachOnDrop: no detach; SR17 FreeOnDrop: no return to Free; SR18 install: refusal path drops in binding order (no explicit order); SR25 reserve_detach: Taken refused; SR32 DR1 dropped; SR39 DR2: DrawCandidate dropped; SR50 K6: the claimed copy is not unlinked; SR60 K10: index removal before the append (swap); SR74 reserve_info: Claiming counted as a copy; SR75 reserve_slot: i >= count -> i > count |
| `copy_predicate_table` | SP02 ce == e answers true; SP05 MapLeaf answers true; SP06 MapLeaf answers false; SP09 LPID answers !dirty; SR20 install: success keeps the free half (not forgotten) |
| `prev_epoch_record_under_latch` | SE01 E2': no previous-epoch write; SE06 E2': VictimWritten dropped; SE07 E2': ImageAppended dropped; SE09 E2': append before VictimWritten (swap) |
| `reserve_table` (it failed; a later test then hung to the run's timeout) | SR09 link_newest: an empty list's oldest not set; SR29 install: not linked; SR35 DR2: the Free test negated |
| `data_phase_writes_and_adopts` | SS13 D1: the in-flight test negated; SS25 D1: mark_written dropped; SS27 D1: the record's epoch is e |
| `prev_epoch_mapleaf` | SE03 E2': the list-open test negated; SE10 E2': a MapLeaf keyed as an LPID |
| `data_phase_skips_listed` | SS01 D0: the list's image check negated; SS02 D0: k = e (not e - 1) |
| `prev_epoch_older` | SE02 E2': == Some(ce) -> != Some(ce) |
| none: the binary hung (the reserve full, a draw-only loop never ends) | SR72 reserve_acquire: the claim dropped (draws only) |

**Survivors: 67**, each with its class (`equivalent`; `judged later` = a named mutant of A-3c-C-D or A-3c-C-E covers the behaviour; NIT-6/NIT-7 = section 8; F1/F2 = section 7):

| Id | Cat. | Mutant | Class | Why |
|---|---|---|---|---|
| SE04 | 1 | E2': the list-open refusal dropped | equivalent | every flip opens the list, so a victim at e-1 always finds it open |
| SE08 | 4 | E2': deregister moved to the function's end | equivalent | the guard drops before evict_victim returns; D1 decides under the latch |
| SE12 | 4 | E2': registered only after the write | equivalent | here: D1 decides under the latch the evictor holds (the register's other reader, A-3c-C-C's drain, is not built yet) |
| SI02 | 1 | deregister_release checks the mark (Acquire) | equivalent | differs only on a marked store |
| SI03 | 1 | in_flight answers false | equivalent | as SS12 |
| SP03 | 2 | ce > e -> ce >= e | equivalent | unreachable after ce == e returned |
| SP04 | 1 | ce > e refusal dropped | equivalent | content epochs never exceed e on a correct build |
| SR01 | 3 | find: chain bound 0..=len -> 0..len | F1 | collision chain: only a full-length chain with a miss differs |
| SR05 | 6 | index_insert: the old head is not chained | F1 | collision chain: a second key in a bucket loses the first (no test has two keys in one bucket) |
| SR07 | 6 | index_remove: the removed slot's link is not cleared | equivalent | a removed slot is reachable from no bucket head; index_insert overwrites its link |
| SR08 | 6 | link_newest: the slot's older link not set | F1 | middle unlink: unlinking a copy that is not the oldest corrupts oldest/newer (claims and D2 here only unlink the oldest) |
| SR12 | 2 | K2: seq > last -> seq >= last | judged later | a claim re-picks a latched candidate: EXHAUST-BLOCKING-CLAIM's behaviour, A-3c-C-E form (ii) |
| SR13 | 1 | K2: the seq > last condition dropped | judged later | as SR12 |
| SR14 | 1 | K2: a non-copy in the copies' list is not refused | equivalent | only copies are linked: K6 and reserve_detach unlink in the hold that changes the state |
| SR16 | 7 | FreeOnDrop: ReserveUnlatched dropped | NIT-6 | release_unused's ReserveUnlatched |
| SR22 | 4 | release_unused: latch released before Detached | equivalent | Detached and Free both follow the release in either order; draws skip a Taken slot |
| SR23 | 6 | reserve_detach: a copy is not unlinked | F1 | D2 leaves its copy in the copies' list: the next claim meets a Free slot there (XX000); no test claims after the data phase |
| SR24 | 6 | reserve_detach: a copy is not unindexed | F1 | D2 leaves a stale bucket link to a slot that is reused: needs a collision |
| SR26 | 1 | reserve_free: the not-Detached refusal dropped | equivalent | every caller passes a Detached slot |
| SR31 | 1 | install: the not-Taken refusal dropped | equivalent | an install is reachable only on a ReserveFrame, whose slot is Taken |
| SR36 | 5 | DR2: the try made blocking | judged later | RESERVE-DRAW-BLOCKS, A-3c-C-D t_step2_stale_draw |
| SR37 | 1 | DR3: the after-check's condition dropped | NIT-7 | draw after-check |
| SR38 | 1 | DR3: the after-check's early return dropped | NIT-7 | draw after-check |
| SR40 | 7 | DR3: ReserveLatched dropped | NIT-6 | the draw's ReserveLatched |
| SR41 | 7 | DR3 stale: ReserveUnlatched dropped | NIT-6 | the draw's stale-path ReserveUnlatched |
| SR43 | 1 | K1 dropped | NIT-7 | claim before-check (K5's after-check stops a claim that finds a copy; one with none answers None) |
| SR44 | 1 | K4 refused: last not advanced | judged later | as SR12 |
| SR45 | 1 | K5 stale: last not advanced | equivalent | K2 re-chooses the oldest current copy and K5 compares that fresh choice |
| SR46 | 1 | K5: re-check drops the seq | equivalent | inside one gated claim a page has one copy: the key fixes the install |
| SR47 | 1 | K5: re-check drops the key | equivalent | next_seq strictly increases: the seq fixes the install |
| SR48 | 1 | K5: the after-check's condition dropped | NIT-7 | claim after-check |
| SR49 | 1 | K5: the after-check's early return dropped | NIT-7 | claim after-check |
| SR51 | 5 | K4: the try made blocking | judged later | EXHAUST-BLOCKING-CLAIM, A-3c-C-E t_epoch_reserve_two_exhausters form (ii) |
| SR55 | 7 | K5 stale: ReserveUnlatched dropped | NIT-6 | the claim's stale-path ReserveUnlatched |
| SR56 | 1 | K8: the header check dropped | equivalent | the copy's bytes are the engine's own (installed from the page's latched frame) |
| SR57 | 2 | K8: the header keeps the bytes' epoch (not the copy's content epoch) | F1 | header epoch lag (OP-B1): every test copy has header epoch = content epoch |
| SR58 | 1 | K8: the check before the write dropped | NIT-7 | the claim's pre-write check (§9.2 item 5) |
| SR61 | 1 | K10: the Claiming check dropped | equivalent | the claimed slot is changed by no one else while the claim holds its latch |
| SR62 | 6 | K10: the index entry is not removed | F1 | K10 leaves the index entry: chains merge on reuse and can hide a later copy; needs a collision |
| SR64 | 4 | K10: ImageAppended before the reserve's change | NIT-6 | K10's ImageAppended before the state change |
| SR65 | 4 | K10: deregister before ImageAppended | NIT-6 | K10's deregister before ImageAppended |
| SR73 | 1 | reserve_acquire: no start again (one pass, then Invalid) | F2 | reserve_acquire's start-again: needs every candidate latched during one pass |
| SS03 | 3 | D1: frames 0..N-1 | F1 | D1 skips frame N-1: no fixture uses frame 40 |
| SS04 | 3 | D1: frames 1..N | F1 | D1 skips frame 0: the data-phase fixtures leave frame 0 empty (ckpt_fixture(31,[1..6]) puts Lpid 6 there) |
| SS05 | 3 | D1: frames 0..=N | equivalent | frame N is Reserved, skipped by the Resident test |
| SS08 | 4 | D2 before D1 (swap) | F2 | D2 before D1: an LPID first touch racing the data phase |
| SS10 | 1 | D1: the frame_info LPID test dropped | equivalent | the pin's and the latch's LPID tests decide |
| SS11 | 1 | D1: the pin's LPID test dropped | equivalent | the latch's LPID test decides |
| SS12 | 1 | D1: the in-flight test dropped | equivalent | D1 decides under the latch; the evictor appends and cleans before it releases |
| SS14 | 5 | D1: the blocking latch made a try (skip if latched) | F2 | D1's wait made a try: a frame a reader or a first touch holds is skipped |
| SS16 | 1 | D1: the freed test dropped | equivalent | mark_freed clears dirty and mark_dirty refuses a freed page |
| SS19 | 1 | D1: the listed test dropped (OP-B4) | equivalent | OP-B4: a listed page is clean or at content epoch k+1 |
| SS20 | 1 | D1: the header check dropped | equivalent | the frame's bytes are the engine's own |
| SS21 | 2 | D1: the header keeps the bytes' epoch | F1 | header epoch lag (OP-B1) |
| SS22 | 1 | D1: the check before the write dropped | NIT-7 | D1's pre-write check (§9.2 item 5) |
| SS23 | 4 | D1: append before the write (swap) | equivalent | nothing reads the list before the map phase, which follows on the same thread; a failed write marks |
| SS26 | 6 | D1: supersede dropped | equivalent | old.epoch <= ce < e: supersede is a no-op past its refusals |
| SS28 | 4 | D1: mark_written before the entry set (swap) | F2 | mark_written before the entry set: matters only if the MapLeaf is evicted between |
| SS33 | 5 | D2: the blocking latch made a try (skip if latched) | judged later | STEP2-NO-WAIT, A-3c-C-D t_step2_waits_for_claimed_copy |
| SS35 | 1 | D2: the content-epoch filter dropped | equivalent | no copy has content epoch above k |
| SS36 | 1 | D2: the header check dropped | equivalent | the copy's bytes are the engine's own |
| SS37 | 2 | D2: the header keeps the bytes' epoch | F1 | header epoch lag (OP-B1) |
| SS38 | 1 | D2: the check before the write dropped | NIT-7 | D2's pre-write check (§9.2 item 5) |
| SS42 | 4 | D2: unlatch before detach (swap) | F2 | D2 unlatches before it detaches: a racing claim re-writes the copy (XX000) |
| SS43 | 4 | D2: detach before the append (swap) | equivalent | an LPID copy is never looked up, and D2 holds its latch throughout |
| SS47 | 7 | D2: LatchQueued dropped | NIT-6 | D2's LatchQueued |
| SS49 | 1 | D0: the mark check dropped | NIT-7 | D0 (D1's pin and D2's latch check the mark themselves) |

## 5. Work 0 (a): the worker's third ESCALATE

Work 0 (a) reads "7.25, or later with no change to §5.6 'Reserve', §13 step 2's data phase or §15 S3". The base carries 7.27. The gate compared 7.25 (sha256 `246ecc38…`) with the base's text, sentence by sentence, in the three places:
- §5.6 "Reserve" gained exactly R-1's sentences and CLAIM-UNLINK-BEFORE-RECORD. That is the text amendment r2 binds (A1–A7).
- §13 step 2's first paragraph and data phase are byte-identical.
- §15 S3's first-touch case is unchanged. Cases were only added: step 2 as a stand-in caller, a `Commit` through the critical section, `H` raised again.

The STOP is cleared on content. The amendment should have re-dated Work 0 (a), as its B1 did for A-3c-C-C (NIT-1).

## 6. RW-1: the defect

**Where.** `nucleus/v3/crates/nucleus-store/tests/fs_race.rs`, `flip_case_a`, Work 9.10's added loop at lines 621–631 and its assertion at 646–649. The assertion is "T's event after its second look was {after:?}, not its end".

**What happens.**
- After `pz.release_all()` at `SweepEnded`, T resumes while the controller still holds C's latch. This is by design: "T must look again … once the latch is let go, T takes C". So T retries its busy pass, and every look fires a reported `SweepStep`.
- The new loop skips each `Seen(SweepStep)` but counts it against `BOUND` (256).
- When the controller is descheduled between reading `next` and `drop(victim)`, T's backlog passes 256 events. The loop then ends with `after` still at its initial `Event::Disconnected`. The channel cannot disconnect, since the controller holds a sender.
- Every other assertion of (a) still holds: T takes C, and X's flip returns 2.

**Evidence.**
- On the pristine build of the tip, under the gate's own load, `flip_pending_needs_own_pass` passed 299 of 300 runs, then 1,279 of 1,282. All four failures are this panic (`fs_race.rs:647`, exit 101).
- The base `17f5ee92`'s version, rebuilt from the base source (confirmed by its strings), passed 1,500 of 1,500 on the same host meanwhile.
- `ck_race` passed 300 of 300.

**Why it is a defect.** It fails on a correct build, it is new with this card, and every later fresh gate and promote runs it. FAST-TRACK §3 treats any flaky test outside its two named ones as a finding.

**The fix (test code only, Limit 3).** Bound the loop by something a correct build bounds. One way: skip `SweepStep` events without counting them toward `BOUND`. While C is latched, T's pass is busy and retries rather than restarts. Its retries end at its first look after `drop(victim)`, which precedes the loop. So the stream is finite. Keep (a)'s other changes, and (b) and (c), as they are.

**The re-gate.** Ruling 1's other findings stand, and this verdict's evidence covers all unchanged code. A re-gate of the rework needs the fresh gate, the changed test (with a repeat count that shows the flake gone, for example 2,000 runs), and whatever F1 tests the rework takes in.

## 7. Follow-ups

**A-3c-C-B-F1: single-thread test gaps in the reserve and the data phase.** Each item is cheap to add to `ck_unit.rs`, and the rework may take them in.
- (a) **Collision chains.** `reserve_table`'s keys `Lpid(1..3)` fall in buckets 5, 2 and 7 of 8. No `ckpt_fixture` test holds two colliding copies at once, though `Lpid(6)` and `Lpid(8)` share bucket 6 of 16. So SR05 (`index_insert` loses the old head), SR62 (K10 keeps a stale entry), SR24 (D2 keeps one) and SR01 survive. At R-1-memory's server default (`R` 28,640 in 65,536 buckets) chains are common, and a lost chain makes a copy unfindable: R-1's own hazard, plus a second copy allowed. Needed: two copies in one bucket, each found, the install refused for each, each removed head-first and tail-first, and `reserve_find` after each.
- (b) **The copies' list.** Every claim and D2 unlink here takes the oldest copy, so SR08 (`link_newest` leaves `older` unset) survives. No test claims after the data phase, so SR23 (D2 leaves its copy in the list) survives. Needed: a claim that skips a stale oldest candidate, a D2 that unlinks a non-oldest copy, and a claim after D2.
- (c) **Header epoch lag (OP-B1).** Every test copy and every D1 frame has header epoch equal to content epoch, so K8's, D1's and D2's header rewrites are unpinned (SR57, SS21, SS37). Two stand-in flips, the first abandoned, can build a page whose header epoch lags its content epoch. The read-back's `page::verify` would then refuse the slot.
- (d) **D1's first and last ordinary frames.** The data-phase fixtures leave frame 0 and frame N−1 empty. `ckpt_fixture(31, [1..6], …)` puts `Lpid(6)` in frame 0, and no fixture uses frame 40. So SS04 and SS03, which skip a dirty page that image `k` needs, survive.

**A-3c-C-B-F2: orders only a concurrent observer sees.**
- (a) The register's lifetime and K10's index removal against the append: OWN1, OWN2, OWN3. The card's tests and A-3c-C-D's OS-thread variants cannot see them. The gate's two model-checker probes (`tools/probe_claim.rs`, `tools/probe_register.rs` in `~/.cache/nv3-review/gate-A-3c-C-B/`) catch them and pass on the tip. Adopting them, or an equivalent harness test, in A-3c-C-D or A-3c-C-E closes this.
- (b) D1's wait and order under contention: SS14 (D1's blocking latch made a try, which skips a frame a reader or a first touch holds), SS08 (D2 before D1), SS28 (`mark_written` before the entry set), SS42 (D2 unlatches before it detaches), and SR73 (`reserve_acquire`'s start-again).
- None of these is named in A-3c-C-D's or A-3c-C-E's mutant tables. Those name RESERVE-DRAW-BLOCKS, EXHAUST-BLOCKING-CLAIM and STEP2-NO-WAIT, which cover SR36, SR51, SR12, SR13, SR44 and SS33.
- Needed: a test that makes D1 meet a frame another thread holds (a reader's shared latch, a first touch mid-copy), shows D1 waiting (`LatchQueued`) and the page's epoch-`k` content reaching the list; the same with an LPID first touch racing D2.

**A-3c-C-B-F3: the reserve's table is outside the memory account** (ruling 4). 74–82 bytes per reserve frame, 2.03 MiB at the server default, is in neither `o_frame` nor `R_fixed`. R-1-memory §4.1/§5.1 and the build's report should count it. This should ride on A-3c-C-F1's card, which already bounds the per-frame overhead from the real structures, and land before any open sizes memory from `o_frame`.

## 8. NITs

- NIT-1: Work 0 (a) still names draft 7.25; amendment r2 did not re-date it (section 5).
- NIT-2: J2 and K7 attribute the `InFlight` guard to A-3c-C ("as A-3c-C Work 6"). A-3c-C built `register`/`deregister` only, and its Work 6 is a "not this card's" note.
- NIT-3: `ckpt_fixture` begins `assert_eq!(super::min_f(3), 46)`, a panic in a helper outside `#[test]`, against Limit 4. The fixture is generic so that A-3c-C-E runs it under the harness, where S-STORE 7.27 asks that no test panic. It should return `Err`.
- NIT-4: `ckpt_fixture` evicts MapLeafs `0..=(lpids − 1) / 4`. For `lpids` divisible by 4, the last MapLeaf, `lpids / 4`, is left resident and dirty. Every caller passes 31.
- NIT-5: D1's `Step2Write`, `ImageAppended` and `Adopting` fire with `key` from `frame_info`, read before the pin. If the frame's page changes between `frame_info` and `pin_frame`, those hooks name the old page; the write itself uses `g.key()`. Use `PageKey::Lpid(x)`.
- NIT-6: hooks no test observes: the release path's and both stale paths' `ReserveUnlatched` (SR16, SR41, SR55), the draw's `ReserveLatched` (SR40), K10's hook order (SR64, SR65), and D2's `LatchQueued` (SS47).
- NIT-7: mark-check halves, the class verdict A-3c-C ruled a NIT:
  - the draw's and the claim's before- and after-checks (SR37, SR38, SR43, SR48, SR49);
  - the pre-write checks of the claim, D1 and D2 (SR58, SS22, SS38);
  - D0 (SS49).

  Unlike the list's leaf mutex, a hook can place the mark between the two checks here (`DrawCandidate`, `ClaimCandidate`, `ClaimWrite`, `Step2Write`, `Step2CopyWrite`), so each half is testable. A frame the draw or the claim hands out after a mark feeds only in-memory work. A pre-write check guards a write to a fresh slot that no image references. The code has every check.

## 9. Anomalies

- **Work 0 (b) and Work 9.10.** The worker built J2's guard and changed (a)/(b)'s timing, flagging both as ESCALATE rather than stopping. Both are ruled on above.
- **The sweep was stopped and restarted once** at 02:47, to narrow the binaries by the reachability argument (section 4.3). The 17 results recorded before the stop are kept; the in-flight runs were killed and re-run from fresh extracts. No result was taken from a killed run.
- **Concurrency.**
  - Mutant jobs never exceeded 6 at once.
  - Three non-mutant jobs ran beside 6 mutant jobs on the pristine binaries: RW-1's reproduction loops, the base-check build (one `fs_race` build and 1,500 runs) and a frame-layout probe build. The added load is the kind that exposes RW-1. The base's 1,500 runs shared it.
- **Earlier attempt.** The worker's earlier attempt was killed with a mutant applied in the worktree and reverted it by hand. The gate never used the worktree: every run is on extracts of the committed tip.
