Card: A-3c-C-D
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 6b2d6473-8fef-46e3-894b-2a11b37130fd (T3 Code review sub-agent, the independent P gate for A-3c-C-D, tier R; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; this agent wrote neither the card, its amendments (A-3c-C-B-F2 r3, rulings E3 and E3b, A-3c-C-C-F4) nor any commit of the branch, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 9dd4d2ef73fe79584330ca896e1ebec58b81f3b8
Mutants: each on its own fresh `git archive | tar -x -m` extract of the commit from the main repository's objects (nucleus/v2 beside nucleus/v3), a copied pristine target with nucleus-store's and nucleus-env's artifacts deleted, each named test run twice with --exact, and the whole ck_step2 binary once (28 threads, 150 s limit) | card rows: 1 STEP2-NO-WAIT -> t_step2_waits_for_claimed_copy 2/2; 2 IMAGE-RECORD-AFTER-RELEASE -> t_step2_waits_for_claimed_copy 2/2; 3 IMAGE-SLOT-REUSED -> t_step2_slot 2/2; 4 MAP-PHASE-DROPS-CLAIMED-COPY -> t_step2_map_copy 2/2 (the gate's spec-worded form 4g also 2/2); 5 MAP-HOME-SLOT-REUSED -> t_step2_current_home 2/2; 6 MAP-PHASE-SKIPS-VICTIM -> t_step2_victim 2/2; 7 MAP-SOURCE-UNCHECKED -> t_step2_source 2/2, t_step2_map_copy 2/2; 8 MAP-POSITION-AS-LPID -> t_step2_namespace 2/2; 9 ADOPT-LISTED-HOME -> t_step2_adoption 2/2; 10 IMAGE-LIST-GROWS -> t_step2_allocation 2/2; 11 MAP-COPY-NOT-DETACHED -> t_step2_stale_detach 2/2; 12 RESERVE-DRAW-BLOCKS -> t_step2_stale_draw 2/2; 13 MAP-INNER-FROM-CURRENT -> t_step2_two_checkpoint 2/2; 14 IMAGE-REF-NOT-SET -> t_step2_two_checkpoint 2/2 (M5-only form 14b also 2/2); 15 MAPLEAF-HOME-LEAKED -> t_step2_current_home 2/2; 16 MAPLEAF-CLEAN-NOT-COPIED -> t_step2_reload 2/2; 17 MAP-ROOT-CURRENT -> t_step2_namespace 2/2; 18 MAP-POSITION-FROM-ROOT -> t_step2_namespace 2/2 (key-only form 18b also 2/2); 19 LEVEL-IMAGE-REF-STALE -> t_step2_two_checkpoint_growth 2/2; 20 EPOCH-K-HOME-CURRENT -> t_step2_two_checkpoint_adoption 2/2; 21 TAKEN-BEFORE-READ -> t_step2_take 2/2; 22 SLOT-NO-RECHECK -> t_step2_take 2/2 and 1000/1000; 23 CLAIM-UNLINK-BEFORE-RECORD -> t_step2_claim 2/2; 24 RECHECK-IGNORES-RECORD -> t_step2_record 2/2; 25 RECHECK-RECORD-FIRST -> t_step2_record_order 2/2; 26 NULL-BASE-UNCHECKED -> t_step2_record_null 2/2; 27 PENDING-HOME-FREED -> t_step2_current_home_pending 2/2; 28 D1-TRY-LATCH -> t_step2_d1_wait 2/2 (form (b) alone, 28b, also 2/2); 29 D2-BEFORE-D1 -> t_step2_phase_order 2/2; 30 ADOPT-UNPIN-BEFORE-ENTRY -> t_step2_adopt_order 2/2; 31 COPY-RELEASED-BEFORE-DETACH -> t_step2_copy_release 2/2; 32 ACQUIRE-NO-START-AGAIN -> t_step2_starts_again 2/2 and 1000/1000; 33 CLAIM-UNINDEXED-BEFORE-APPEND -> t_step2_claim_overlap 2/2 and 1000/1000; 34 DRAIN-SKIPS-RESERVE -> t_step2_drain_reserve 2/2 (case (b)); re-applied PREV-EPOCH-NOT-REGISTERED -> t_step2_victim 2/2 (the implementer's form, and the gate's victim-only form Pg 2/2) | gate's own: OWN-A ClaimAppended after the reserve's mutex block -> t_step2_claim_overlap 2/2 (ck_unit claim_record_under_latch passes); ClaimAppended before the append -> t_step2_claim_overlap 2/2 (ck_unit passes); ClaimAppended not fired -> t_step2_claim_overlap 2/2, ck_unit claim_record_under_latch; OWN-B M4 (i) tries the claimed copy's latch -> t_step2_claim, t_step2_record_null, t_step2_record_order 2/2 each (step-budget panic); OWN-C the take from a slot not recorded -> no ck_step2 test fails, t_step2_take HANGS (F1); OWN-D S-STORE §5.6's EXHAUST-BLOCKING-CLAIM -> no ck_step2 test fails, t_step2_starts_again HANGS (F1) | other tests hung by card rows: 1 and 2 -> t_step2_drain_reserve; 22 -> t_step2_record_order; 28 -> t_step2_phase_order (F1) | A-3c-C-C-F3's orders (that gate's own sweep edits): SS04 -> t_step2_stale_detach 2/2; SS06, SS07, SS11, SS17, SE01, SG02 -> every ck_step2 test passes | pristine: whole binary 1500/1500 (3 x 500 at once); t_step2_starts_again, t_step2_claim_overlap, t_step2_drain_reserve 1000/1000 each with --exact
Followups: A-3c-C-D-F1, A-3c-C-C-F3

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `9dd4d2ef73fe79584330ca896e1ebec58b81f3b8`.

- **The fresh gate passes.** It ran on scaffold `5dda0a2f` and ended `GATE EXIT=0`. There are 106 `test result:` lines, all `ok`: `ck_step2` 28 passed, `ck_unit` 27 passed.
- **Every named mutant is caught.** Each of rows 1–34 and the re-applied PREV-EPOCH-NOT-REGISTERED was run on its own fresh extract, and its named test failed both runs.
  - Rows 22, 32 and 33 also failed 1000 of 1000 runs, each always at the same check.
  - The pristine build passed 1500 of 1500 whole-binary runs. It also passed 1000 of 1000 `--exact` runs of 24, 20b and 15b.
- **The amendments are sound** against S-STORE §13 and §5.6 (§4). That includes the test-only `ClaimAppended` hook in `claim_recorded`.
- **One new defect class, F1: tests that hang instead of failing.**
  - Three tests hang under four card mutants: rows 1, 2, 22 and 28. Each of those mutants is still killed by its own named test.
  - Two more tests hang under the gate's own §5.6 and take faults.
  - The card's Traps call such a hang a test defect, and `t_step2_phase_order`'s second wait breaks Limit 3.
  - These are not REWORK causes under FAST-TRACK §2. On the correct build every test ends, every named mutant fails its named test, and the faults are in the controllers' wait sets and error paths, not in what the tests assert.
- **Follow-up status.**
  - A-3c-C-B-F2 is delivered: (b) by variants 20–24, (a′) by E3.
  - A-3c-C-C-F4 is delivered by 15b.
  - A-3c-C-C-F3 is narrowed: SS04 is now caught deterministically, and six orders stay open for A-3c-C-E.

## 1. The gate run

- **The extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` were taken from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off.
  - The scaffold id is `5dda0a2f64c776653dd1aa1da0cf00a3a824a8e4`.
  - Neither file failed to extract.
  - `$fg` was removed afterwards.
- **The command.** It ran from `~/Workspace/neutron-v3` on the full tip id, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-D`. The scope worked. The gate's mutant builds ran beside it.
- **The output.** Below is stdout without the test lines; stderr was empty. No known load or zombie row failed, so no step was re-run.

```
fresh-gate: commit 9dd4d2ef73fe79584330ca896e1ebec58b81f3b8
fresh-gate: base 5dda0a2f64c776653dd1aa1da0cf00a3a824a8e4
fresh-gate: checks passed (5155 files hashed in 1.59 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
advisories ok, bans ok, licenses ok, sources ok
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
api-surface: 29 file(s) clean
STEP api-surface EXIT=0
GATE EXIT=0
```

## 2. Scope, base and the trial merge

- **Commits.** There are 12 commits over the base `9d937c43`: 11 from the runner's attempts and the E3b commit.
- **Files.** The changed files are `src/buf/pool.rs` (+7), `src/buf/reserve.rs` (+8/−3), `tests/ck_step2.rs` (+5184), `tests/ck_unit.rs` (+1) and `tests/wb_support/ckpt.rs` (+119/−2).
  - Every one is in Touch only, and no protected path is touched.
  - The card's scope line and its grep line pass on the tip, and the worktree is clean.
  - `src/` gains no `unsafe`, `unwrap`, `expect` or `panic`. The new pub variant is documented.
- **The scaffold moved.** It went from `9d937c43` to `5dda0a2f` (C-2d), which touches only `crates/nucleus-sql` and `verdicts/C-2d.md`. `git merge-tree --write-tree nucleus/v3-scaffold card/v3-A-3c-C-D` is clean (tree `0a0f829b…`).
- **The worker's own scratch.** Attempt 3 says a killed run once left a mutant in the worker's worktree, reverted by re-editing. The branch's `src/` diff is the hook and its doc lines only, and the gate's pristine extract of the commit builds and passes. No mutant residue is on the branch.

## 3. Host smoke

The card has no Host smoke section, so nothing was run. No code in the diff calls `systemd-run` or a bus socket.

## 4. The amendments, ruled

- **A-3c-C-B-F2 (b): variants 20–24 and rows 28–32 are sound.** Each variant pins one order with a pause on OS threads:
  - 20: §5.3's blocking wait on a latched frame, over the data phase's dirty frames at `≤ k`;
  - 21: the frames before the copies (A-3c-C-B's OP-B2). Without that order, a copy installed after D2 has passed its frame is lost;
  - 22: §4.1's pin on the MapLeaf ends only after the entry is set;
  - 23: §5.6, "No thread returns a frame to the reserve while it holds the frame's latch", together with the claim's re-check;
  - 24: §5.6, "starts again from the draw, and neither ever blocks".
  - Each pause finds the state Work names, and the test asserts that state at the pause.
  - The test-only reserve callers in 24 are within OP-D7.
- **E3, the hook: acceptable.** `fire_wb(HookPoint::ClaimAppended, page, f)` sits in `claim_recorded` after `list.append(..)?` returns and before `reserve_lock()`.
  - **Holds.** It fires holding the claimed frame's latch and the caller's holds, the same holds as `ClaimWritten` (K9). It adds no lock-order edge, since the hook mutex is a leaf.
  - **No behaviour without a hook.** Without `test-hooks`, `fire` is `let _ = (point, key, frame)`. With `test-hooks` and no hook installed, it takes and drops the hook mutex, as every hook point does: no state changes and no error path changes. A refused append returns before the hook.
  - **Under a harness.** It adds one schedule point inside K10's window, which only widens what an explorer can interleave there.
  - **What it observes.** It fires at the instant §5.6's sentence is about: "the claim appends the record before it makes the copy unfindable". That overlap is what §13's re-check order (reserve, then list) depends on.
  - **Doc.** The variant's doc matches E3's proposed text.
  - **The placement is pinned.** The gate's sweep of the changed function moved the hook after the mutex block, moved it before the append, and removed it. `t_step2_claim_overlap` catches all three. `ck_unit`'s trace catches only the removal, so 20b is the test that pins where the hook sits.
- **A-3c-C-C-F4: variant 15b and row 34 are sound, and the test goes beyond the card's form.**
  - Case (a) is the card's LPID form, which this build makes impossible. It asserts the preventing state instead, as the card allows:
    - `step2_copy` latches every reserve frame blocking, so D2 itself waits on a `Claiming` LPID copy before `MapPhaseStarted`;
    - the drain then reports no wait;
    - after D1, no LPID page of content epoch `≤ k` needs a copy.
  - Case (b) is a claim of a map copy, registered after D2 passed its frame. The drain reports `MapDrainWait` on frame N and queues on its latch, as §13 requires: the map phase starts once no write of epoch-`k` content is in flight, "whether a claim (§5.6) … it waits on each such write's latched frame".
  - Row 34 is caught by the order of C's waits alone; under it, every other `ck_step2` test passes. On this code the drain's reserve branch is data-redundant:
    - an LPID claim cannot be in flight at M0;
    - M4 (i) waits on a map copy's claim anyway.
  - 15b pins the order §13 states. That is recorded here as an observation, not a gap.
- **E3b: sound.** The one line in `ck_unit.rs` is the minimal consequence of E3: `claim_record_under_latch`'s exhaustive trace names the hook between `ClaimWritten` and `ImageAppended`. Nothing else in that file changed.

## 5. Work 0

- **(a) holds.** When M4 (ii) finds no frame and no load in flight, it breaks with `seen_newer` false. It then goes to (iv)/(v) under `I`'s latch, with no reserve look between.
- **(b) holds.** E6 fires `MapLeafRefSetting` after `drop(v)` and before `set_mapleaf_ref`. At that point it holds `pin_frame_internal`'s pin and no latch.

## 6. The variants

- **Every race is placed by a pause.** Each threaded variant's deciding event comes from one of two sources:
  - a thread held at a hook;
  - the report of a thread blocked on a latch that a held thread owns.
- **Single-threaded steps.** The writers' steps in the source, take, record, adoption and adopt-order variants run on the controller while C is held.
- **Release-then-assert and "first event decides" hold in every controller, except the paths listed in §8.** Each controller records at the pause, releases, joins, and only then asserts.
- **The oracle is independent.**
  - `EpochOracle` and S2 are A-3c-C-C's.
  - Each test feeds the oracle every write the image it checks contains.
  - `s2_read_image` verifies each page's CRC and id, so the fixture's repeated markers above LPID 48 cannot hide a misdirected entry.
- **The judgment calls are accepted.**
  - `wide_fixture` for `lpids` 39 and 63: `ckpt_fixture` refuses more than 32, because its `evict_out` meets pages the clock already evicted. The substitute has the same steps and markers, and those variants predict no slot.
  - 11 arms `ClaimLatched` at the start: only W claims there, and arming after the release would race W.
  - The forms of rows 2, 9, 12, 18 and 19 each read the card's code form faithfully. For row 12, the blocking draw keeps the `LatchQueued` report that every blocking reserve latch makes on this code.

## 7. Mutation evidence

| Row | Named test | Runs | The check it fails at | Whole binary |
|---|---|---|---|---|
| 1 STEP2-NO-WAIT | waits_for_claimed_copy | 2/2 | first event `MapPhaseStarted` | 1 fails, drain_reserve HANGS |
| 2 IMAGE-RECORD-AFTER-RELEASE | waits_for_claimed_copy | 2/2 | register 0 at the pause | 5 fail, drain_reserve HANGS |
| 3 IMAGE-SLOT-REUSED | slot | 2/2 | slot `Free` after the append | 16 fail |
| 4 MAP-PHASE-DROPS-CLAIMED-COPY | map_copy | 2/2 (4g 2/2) | page 7 `0xC7` | 9 fail |
| 5 MAP-HOME-SLOT-REUSED | current_home | 2/2 | reload `Corrupt` (XX001) | 1 fails |
| 6 MAP-PHASE-SKIPS-VICTIM | victim | 2/2 | `Done("C")` first | 1 fails |
| 7 MAP-SOURCE-UNCHECKED | source; map_copy | 2/2; 2/2 | `Internal` (write decision); `0xC7` | 9 fail |
| 8 MAP-POSITION-AS-LPID | namespace | 2/2 | `Internal`, K8's header check | 26 fail |
| 9 ADOPT-LISTED-HOME | adoption | 2/2 | `Internal`, a second record | 11 fail |
| 10 IMAGE-LIST-GROWS | allocation | 2/2 | 53200 `OutOfMemory` | 1 fails |
| 11 MAP-COPY-NOT-DETACHED | stale_detach | 2/2 | slot `Copy` at `MapDetached` | 1 fails |
| 12 RESERVE-DRAW-BLOCKS | stale_draw | 2/2 | X's `LatchQueued` on frame N | 1 fails |
| 13 MAP-INNER-FROM-CURRENT | two_checkpoint | 2/2 | X `0x11` | 27 fail |
| 14 IMAGE-REF-NOT-SET | two_checkpoint | 2/2 (14b 2/2) | `Internal` at M6 (14b: no image ref) | 28 fail |
| 15 MAPLEAF-HOME-LEAKED | current_home | 2/2 | allocation at 59, oracle 11 | 5 fail |
| 16 MAPLEAF-CLEAN-NOT-COPIED | reload | 2/2 | X `0x11` | 11 fail |
| 17 MAP-ROOT-CURRENT | namespace | 2/2 | root at level 3 | 3 fail |
| 18 MAP-POSITION-FROM-ROOT | namespace | 2/2 (18b 2/2) | `Internal`, a copy keyed as a MapInner | 28 fail |
| 19 LEVEL-IMAGE-REF-STALE | two_checkpoint_growth | 2/2 | X `0x11` | 3 fail |
| 20 EPOCH-K-HOME-CURRENT | two_checkpoint_adoption | 2/2 | X `0x11` | 1 fails |
| 21 TAKEN-BEFORE-READ | take | 2/2 | no copy made | 3 fail |
| 22 SLOT-NO-RECHECK | take | 2/2, 1000/1000 | XX001 `Corrupt` | 2 fail, record_order HANGS |
| 23 CLAIM-UNLINK-BEFORE-RECORD | claim | 2/2 | `reserve_find` `None` at the pause | 7 fail |
| 24 RECHECK-IGNORES-RECORD | record | 2/2 | X `0x11` | 1 fails |
| 25 RECHECK-RECORD-FIRST | record_order | 2/2 | X `0x11` | 1 fails |
| 26 NULL-BASE-UNCHECKED | record_null | 2/2 | `MapSourceFrame`/MapLeaf 4 first | 1 fails |
| 27 PENDING-HOME-FREED | current_home_pending | 2/2 | reload `Corrupt` (XX001) | 1 fails |
| 28 D1-TRY-LATCH | d1_wait | 2/2 (28b 2/2) | `Done("C")` first | 2 fail, phase_order HANGS |
| 29 D2-BEFORE-D1 | phase_order | 2/2 | no `Step2CopyWrite` before C's end | 3 fail |
| 30 ADOPT-UNPIN-BEFORE-ENTRY | adopt_order | 2/2 | entry ≠ record at the pause | 1 fails |
| 31 COPY-RELEASED-BEFORE-DETACH | copy_release | 2/2 | `Copy` and `Some(0)` at the release | 1 fails |
| 32 ACQUIRE-NO-START-AGAIN | starts_again | 2/2, 1000/1000 | `Done("W3")` after one candidate | 1 fails |
| 33 CLAIM-UNINDEXED-BEFORE-APPEND | claim_overlap | 2/2, 1000/1000 | `reserve_find` `None` at `ClaimAppended` | 1 fails |
| 34 DRAIN-SKIPS-RESERVE | drain_reserve | 2/2 | (b): first queueing M4 (i)'s | 1 fails |
| P PREV-EPOCH-NOT-REGISTERED | victim | 2/2 (Pg 2/2) | register 0 at X's pause | 20 fail (Pg 5) |

- **The implementer's anomalies.** None weakens a row.
  - **Rows 4 and 7 are one edit on this code.** A frame at content epoch `≤ k` never coexists with M's record. A record means a claimed copy, a copy means a first touch, and a first touch puts the frame at `k+1`. The gate's own form 4g, worded from the spec's sentence ("builds M from its frame although the list records M's claimed copy"), fails at the same check.
  - **Row 1's M0 half and row 34 are one edit.** Row 1 is caught through its D2 half (C's first event is `MapPhaseStarted`), and row 34 through 15b (b).
  - **Some rows fail at an earlier check than the card names:** 2, 5, 7 on `t_step2_source`, 8, 9, 14, 18, 21 and 27.
    - Each such check is the mutant's own effect. It is placed by a pause or single-threaded, and it is the same on every run.
    - Rows 8, 14 (both forms) and 18 are caught by engine self-checks before the oracle runs. Row 7 on `t_step2_source` is caught by the write decision's refusal (no image ref).
    - Row 7 is still caught by the oracle on `t_step2_map_copy`, and 4g by the oracle as well.
- **The 1000-run counts.** Work 26's counts were re-run for rows 22, 32 and 33; each failed 1000 of 1000 at one message. The pristine counts are in the brief.

## 8. F1: tests that hang instead of failing

Each case below was seen as a timeout of the whole `ck_step2` binary at 150 s on a fresh extract, with the hung test named by the harness. Each of the mutants is still killed by its own named test.

- **`t_step2_drain_reserve` case (a), under rows 1 and 2.**
  - W is paused at `ClaimWritten` holding MapLeaf 2's exclusive latch.
  - A C that does not wait in D2 starts the map phase and queues on MapLeaf 2's frame.
  - The controller releases W only on C's `LatchQueued` on frame N, and otherwise waits for `Done("C")`.
  - Variant 1 runs the same schedule and has MapLeaf 2's queueing in its set; 15b (a) lacks it.
- **`t_step2_record_order`, under row 22.**
  - C takes M with no re-check and walks on to MapLeaf 3. The paused claim Y holds MapLeaf 3's latch, since Y's first touch is of MapLeaf 3.
  - The set holds only M's events and the ends of C and Y.
  - This also falls outside the card's own "For the gate" condition: the held claim holds a latch that the map phase's walk needs once a mutant lets C pass M.
- **`t_step2_phase_order`, under row 28.** Its first loop can end on `Done("C")`, and its second loop then waits for `Done("C")` again. That is Limit 3's "never waits for a second expected event after an unexpected one". `release_c_unless_ended` from `d833ad69` is not used there.
- **`t_step2_take`, under the gate's OWN-C (the take from a slot not recorded).**
  - `touched_and_evicted(..)?`, `last_write(..)?` and `slots.page_evicted(..)?` return from the scope while C is paused at `MapSourceSlot`. The scope's join then waits forever.
  - Limit 3 says a controller "releases all".
  - No other `ck_step2` test fails under OWN-C, so this hang is the binary's only answer to it.
  - The same `?`-while-paused shape is in `t_step2_source` (lines 1229, 1238), `t_step2_record_null` (3667) and `t_step2_adopt_order` (4444). A thread's panic also leaves a paused thread in `stale_detach`, `stale_draw`, `record_case` and `copy_release`, through `joined(..)?`.
- **`t_step2_starts_again`, under the gate's OWN-D (§5.6's EXHAUST-BLOCKING-CLAIM).**
  - W3's claim queues on frame N, which the paused W1 holds.
  - `LatchQueued`/`NO_KEY` is reported only after the deciding loop.
  - So the test hangs on the most direct breach of the sentence it pins ("neither ever blocks").
- **Why it matters.** `gate.sh` has no per-test limit (A-3c-C-C-F2's finding). A regression of any of these kinds would hang `cargo test -p nucleus-store`, and so a gate, instead of failing it. FAST-TRACK §3 treats an external SIGTERM as no REWORK cause by itself, so such a hang can pass as one.

## 9. A-3c-C-C-F3

The A-3c-C-C gate's own sweep edits were applied unchanged (`~/.cache/nv3-review/gate-A-3c-C-C/tools/spec_sweep.py`), each on a fresh extract, against the whole `ck_step2` binary.

- **SS04 is now caught.** That is the copy's frame returned before its latch is released. `t_step2_stale_detach` holds C at `MapDetached` and finds slot 0 `Free` instead of `Detached`, on 2 of 2 runs. SS04 closes here.
- **SS06, SS07, SS11, SS17, SE01 and SG02 survive every `ck_step2` test.** No variant of this card holds a thread between the two steps any of them swaps. F3 stays open for A-3c-C-E with those six.

## 10. Follow-up status

- **A-3c-C-B-F2: delivered**, closing when this card merges.
  - (b) by variants 20–24, whose rows 28–32 are all caught; row 32 failed 1000 of 1000.
  - (a′) by ruling E3's `ClaimAppended`, with variant 20b and row 33 (1000 of 1000). The gate's placement sweep shows 20b pins the hook on both sides.
- **A-3c-C-C-F4: delivered** by 15b, as §4 rules, closing when this card merges.
- **A-3c-C-C-F3: open**, narrowed to six orders (§9), for A-3c-C-E.
- **A-3c-C-D-F1: new.** See §12.

## 11. NITs

- **NIT-1: Limit 1's "nothing else under `src/` changes".** Besides the variant and the call, `reserve.rs` also changed `claim_recorded`'s K10 doc bullet and added a three-line comment at the call. Both are documentation, and they keep the K-list true.
- **NIT-2: a vacuous check in `t_step2_stale_detach`.** The "no `ImageAppended` for `Map { 0, 1 }` after `MapDetached`" check cannot fire. `both(pz.hook(), recorder)` runs the pauser first, so `detached` is set only after C is released, and every append W makes while C is held is logged as before the detach. `records.1 == None` covers the claim, so the test still holds.
- **NIT-3: the post-C `slot_use(s1)` check does not discriminate rows 5 and 27.** In `t_step2_current_home` and `t_step2_current_home_pending`, M5 frees `s1` under those rows, but the map phase's own next write takes `s1` again inside C, so it reads `Used`. Both rows are caught by the reload's §3.3 check instead, which is §15's own observation.
- **NIT-4: a commit that does not build.** `03b2a7f0` does not build: a stray brace, removed by `a5071cf8`. Work says to commit after each step that builds.
- **NIT-5: `ckpt_fixture`'s limit is undocumented.** Its doc should state that it refuses `lpids` above 32. A later card that touches `ckpt.rs` can add it; Limit 2 kept this card from changing the helper.

## 12. Follow-ups

- **A-3c-C-D-F1: no `ck_step2` controller may hang under a card mutant or a refused pool call.** The change is to tests only, in `tests/ck_step2.rs`. Each controller must end on an event that every fault reaches, and must release before it returns:
  - (a) 15b (a) reports C's `LatchQueued` on MapLeaf 2's frame and ends its wait there, as variant 1 does.
  - (b) 17, and 16 likewise, end the wait on C's queueing on any latch Y holds (MapLeaf 3's), or on `MapBuilt` for M.
  - (c) `t_step2_phase_order` never waits for `Done("C")` once it has taken it (`release_c_unless_ended` or a flag).
  - (d) Every `?` taken while a thread is paused becomes release-all, join, then return: `t_step2_take` 2628–2641, `t_step2_source` 1229/1238, `t_step2_record_null` 3667, `t_step2_adopt_order` 4444, and the `joined(..)?` paths named in §8.
  - (e) `t_step2_starts_again` reports `LatchQueued`/`NO_KEY` from W3's spawn on, and ends its deciding wait on W3's queueing.
  - **Acceptance:** each card row 1–34, OWN-C and OWN-D, run against the whole `ck_step2` binary under a time limit, hangs no test, and every named kill is unchanged.
  - The gate's edit table and runner are in `~/.cache/nv3-review/gate-A-3c-C-D/tools/`: `gmut.py` with `impl_mutants.py` and `c_sweep.py`, and `run_row.sh`.
  - Owner: a small test card on `tests/ck_step2.rs`, since A-3c-C-E's Touch only does not include that file.
- **A-3c-C-C-F3 (carried).** These are the six contention-only orders SS06, SS07, SS11, SS17, SE01 and SG02. No hook lies between the two steps each swaps. The fix is A-3c-C-E's harness, or new hooks.
