Card: A-3c-C-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session (T3 Code review sub-agent, the confirming P gate for A-3c-C-B after REWORK 1, tier R, narrow re-gate; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, its amendment r2, the GLM 5.4 runner attempts, the GLM 5.4 rework, nor the first verdict, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 9fa797a3b0ccf0c54b941b8f3c2138906b325ae3
Mutants: re-gate, the gate's own edit strings, each on a fresh `git archive | tar -x -m` extract with a copied pristine target (nucleus-store artifacts deleted), named test only: G1 OWN1 (claim drops its guard right after ClaimWritten) -> claim_register_held_through_append; G2 OWN3 (K10's index removal alone before the append) -> claim_refused_copy_stays_findable; G3 SR05 (index_insert loses the old head) -> reserve_index_chain; G4 SR57 (K8 keeps the bytes' header epoch) -> claim_rewrites_lagged_header; G5 SS03 (D1 over 0..N-1) -> data_phase_first_and_last_frame; G6 own (K10 sets Taken before the append) -> claim_refused_copy_stays_findable; G7 own LIVELOCK (every clean victim reads Busy, so T never takes the freed C) -> on e696a7b6's test caught (fs_race.rs:647, "Disconnected"), on the tip's test HANGS (killed at 240 s; A-3c-C-B-F4) | the implementer's 38 rows (mutants-final.md) not re-run
Followups: A-3c-C-B-F2, A-3c-C-B-F3, A-3c-C-B-F4

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `9fa797a3b0ccf0c54b941b8f3c2138906b325ae3` (base scaffold `cd3bdfa6`). This is a narrow re-gate of REWORK 1 (`e696a7b6`, first written as `21053d7f` on `6d63907a`). That verdict's engine review stands, because no `src/` file changed after it.

- **The rebase is faithful.** `git range-diff 17f5ee92..21053d7f cd3bdfa6..e696a7b6` gives 8 of 8 `=`. `diff <(git diff 17f5ee92 cd3bdfa6) <(git diff 21053d7f e696a7b6)` differs only in blob ids and hunk offsets of `pool.rs`, `wb.rs` and `lib.rs`. So the whole scaffold delta, A-4a-B's `buf/` changes included (`height_override`, `with_writeback_at_floor_for_tests`), is carried byte-identically. `git diff --stat e696a7b6 9fa797a3` touches only `tests/ck_unit.rs` (+1002), `tests/fs_race.rs` (+16 −4) and `tests/wb_support/ckpt.rs` (+67 −2). No `src/` change.
- **RW-1 is closed.** The fixed test passed 4,032 of 4,032 runs, at a 1-minute load of up to about 75. The pre-fix test, built from `e696a7b6` and run beside it at the same moment, failed 7 of 2,016, each at `fs_race.rs:647`.
- **F1 is delivered in full.** F2 is delivered in part.
- **The fresh gate passes:** `GATE EXIT=0`.
- **One new follow-up, F4.** The RW-1 loop no longer bounds a SweepStep-only livelock. A broken build that livelocks T now hangs the test instead of failing it.

## 1. The gate run

- **The extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id is `cd3bdfa68ce32e2654ec52dba5986373bfa49a09`. Neither file failed to extract, and `$fg` was removed afterwards.
- **The command.** It ran on the full tip id under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-B`, from about 06:03 to 06:2x. The soak and the mutant builds ran beside it.
- **The output.** stdout, except for the test lines; stderr was empty apart from the wrapper's `rc=0`:
```
fresh-gate: commit 9fa797a3b0ccf0c54b941b8f3c2138906b325ae3
fresh-gate: base cd3bdfa68ce32e2654ec52dba5986373bfa49a09
fresh-gate: checks passed (5111 files hashed in 1.72 s)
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
- **The result.** There were 88 `test result:` lines, all `ok`. No FAST-TRACK §3 load row appeared, and nothing was re-run.
- **Host smoke.** The card has no `## Host smoke` section.
- **Scope.** `git diff cd3bdfa6...9fa797a3 --stat` lists 15 code files plus this verdict, all inside Touch only. No protected path is touched.

## 2. RW-1

**The change.** In `flip_case_a`, a `SweepStep` is now skipped before `others` is counted. `SweepEnded`, restarts and `Done` still count against `BOUND` (256). Every assertion is kept: `seen_x`, `first_t`, `next == SweepStep`, `done(after, "T")`, T took C, and X's flip returns 2. A pass still requires the first non-step event after the release to be T's `Done`. So what a pass proves is unchanged.

**The soak.** Each run is `--exact flip_pending_needs_own_pass`, from binaries this gate built from fresh extracts.

| Binary | Runs | Failed | Load (1-min) |
|---|---|---|---|
| tip `9fa797a3` (alone, with the fresh gate and mutant builds) | 2,016 (32 × 63) | 0 | 6.6 → 75.6 |
| tip `9fa797a3` (beside the pre-fix run) | 2,016 | 0 | 6.8 → 37.9 |
| pre-fix `e696a7b6` (beside it) | 2,016 | 7, every one at `fs_race.rs:647`, "T's event after its second look was Disconnected" | same |

The load exposes the flake, and the fix removes it.

**Does the bound still guard a livelock? Only partly (F4).**
- The `SweepEnded` count does nothing in case (a). `SweepEnded` is armed there as a pause and is never `report`ed. After `release_all` it sends no event.
- So a T that never takes C after `drop(victim)`, by busy-retrying forever, sends only `SweepStep`s. The loop then never ends.
- Gate mutant G7 shows this. It makes every clean victim read `Busy` (`take_candidate`):
  - `e696a7b6`'s test fails at once, at `:647`;
  - the tip's test hangs, killed by the gate's 240 s timeout.
- `gate.sh` runs `cargo test` with no per-test timeout. So such a regression would hang a fresh gate rather than fail it. It still could not merge, since no `GATE EXIT=0` would come.
- This weakens what the test detects (it now detects by never ending), not what a pass proves. The precedent is A-4a-B-F3, a hang under a mutant treated as a follow-up. So it is a follow-up, not REWORK.

## 3. F1 and F2: the tests

**F1 (a).**
- `bucket_of` is computed from the card's text (`hash64 & (next_pow2(2R) − 1)`), not asked of the build. The test asserts that LPIDs 6, 8, 10, 11, 30 and 62 share bucket 6 and that no other fixture page does.
- `reserve_index_chain` covers find at every link, a miss past a full chain (SR01), and a second copy refused at the head, middle and tail on fresh fixtures (SR05).
- `reserve_index_claim_removes_tail` removes the oldest (tail) entry and then reuses the slot (SR62).
- `reserve_index_data_phase_removes_head` makes the newest copy hold index 0, so D2 removes the head first, and then reuses the slots (SR24). Head-first and tail-first removal are both covered.

**F1 (b).** `data_phase_unlinks_middle_copy` builds the list order 2, 0, 1, so D2's first unlink is the middle copy. A claim after D2 must find nothing (SR08, SR23). Copies are checked as never adopted, and page 4 as adopted.

**F1 (c).** `lag_fixture` builds a real header lag: page 7 is clean at epoch 1, touched after an abandoned flip, then flipped again. It verifies the lag (dirty, ce 2, header 1) before it returns. The three tests check the slot's header epoch and the write log, and run `page::verify` on the read-back (SS21, SR57, SS37).

**F1 (d).** `ckpt_fixture_full` is sound. It returns `Err`, never panics, which also meets NIT-3's concern for the new helper. Its checks:
- `F_min(3) == 46` and the reserve is `41..46`;
- 32 pages are made, with no frame free and no eviction (so 32 LPIDs and 9 MapLeafs fill exactly `N = 41`);
- the flip gives `e == 2`;
- after the nine MapLeaf pre-touches the list holds 4 records with nothing in flight (5 copies, then 4 claims).

The test then asserts `Lpid(32)` is in frame `N − 1` and `Lpid(1)` in frame 1, and that D1 writes all 32: 36 records in all, and D2 writes no map copy.

**F2 (OWN1–3).**
- The register tests read the register from inside the hook, at `ClaimWritten`, `ImageAppended` and `ClaimRecorded`, and at `VictimWritten`, `ImageAppended` and `EvictEntrySet` for the previous-epoch write. `ImageAppended` lies after the append and before the guard's drop, so "held through the append" is read where it holds, in every execution.
- `claim_refused_copy_stays_findable` makes the append fail (the list already records page 1). It checks that the copy is still `Claiming` and findable. This pins K10's order (append, then `Taken`, then unindex) through the refusal path.

**Ruling on the judgment call: accepted.**
- For OWN1 and OWN2, the single-thread read is stronger than the probes: it kills on every execution, where the probes' kills are sampled. It reads the exact property, the register's count after the append.
- For OWN3 the refusal read is a proxy. It catches the reorder, and G6, an extra form, too. But the hazard itself is a concurrent observer in the success path's window between unindexing and the append. Only a concurrent test sees that window. Today only the gate's `probe_claim` covers it, and A-3c-C-D's card, as it stands, does not name it: it names CLAIM-UNLINK-BEFORE-RECORD, the K6 form, only.
- Leaving that window to A-3c-C-D is acceptable only if A-3c-C-D or A-3c-C-E takes it in explicitly. F2 stays open for it (section 5).

**Gate spot-checks.** Six forms written by this gate, each on its own fresh extract, were all caught at the named test:
- G1 OWN1, `:2791`: `in_flight` 0 at `ImageAppended`;
- G2 OWN3, `:2905`: `reserve_find` `None`;
- G3 SR05, `:2099`: `Lpid(6)` `None`;
- G4 SR57, `:2547`: header epoch 1, not 2;
- G5 SS03, `:2676`: 31 written, not 32;
- G6 (K10's `Taken` before the append), `:2896`: `Taken`, not `Claiming`.

G7 is section 2. Every extract and target copy was deleted afterwards.

## 4. Findings

- **F4 (new; non-blocking).** RW-1's loop has no bound on a SweepStep-only livelock (section 2).
- NIT-1: the two register tests `Box::leak` their pool, needed for a `'static` hook. That is harmless in a test binary but leaks one pool per run.
- NIT-2: `others` is incremented for `SweepEnded`, which case (a) never reports. The check is dead, and its comment implies a guard that is not there (F4).

The first verdict's NIT-1 to NIT-7 stand as written; NIT-3 is met for the new fixture only.

## 5. Follow-ups

- **A-3c-C-B-F1: delivered.** All four items, (a)–(d), are in. Their 11 sweep survivors, SR01, SR05, SR62, SR24, SR08, SR23, SS21, SR57, SS37, SS04 and SS03, are killed. This gate re-ran SR05, SR57 and SS03; the implementer's runs cover the rest. Close it.
- **A-3c-C-B-F2: partly delivered; stays open, narrowed.**
  - Delivered: OWN1, OWN2, and OWN3's form, each killed single-threaded.
  - Open (a′): K10's success-path window, with a concurrent observer between the index removal and the append, which is R-1's own hazard. A model-checker test such as the first gate's `probe_claim` (`~/.cache/nv3-review/gate-A-3c-C-B/tools/`) should be adopted in A-3c-C-D or A-3c-C-E, and that card's mutant table should name OWN3.
  - Open (b): unchanged. SS14 (D1's wait made a try), SS08 (D2 before D1), SS28, SS42 and SR73 under contention.
  - A-3c-C-D's card does not yet name either item, so the orchestrator should add them before that card runs.
- **A-3c-C-B-F3: still open.** The reserve's table is outside the memory account. The rework did not touch it, as expected.
- **A-3c-C-B-F4 (new): RW-1's loop does not bound a livelock.**
  - In `fs_race.rs` `flip_case_a`, the loop after `drop(victim)` skips `SweepStep` uncounted. `SweepEnded` is not reported in case (a). A build where T busy-retries forever after C's latch is released therefore hangs the test, and with it `gate.sh`, which has no per-test timeout. Before RW-1's fix it failed at `:647`. Gate mutant G7 shows both.
  - A test-only fix keeps RW-1's flake gone:
    1. after `drop(victim)`, `pz.report(SweepEnded, NO_KEY)`;
    2. count only reported `SweepEnded`s against a small bound. A correct build ends at most the one pass in progress at the drop before T takes C;
    3. keep skipping `SweepStep`s uncounted.
  - Alternatively, give every race binary an outer per-test timeout in `gate.sh`.
  - The fix should land with the next card that touches `fs_race.rs`, or as a mechanical card. It should be checked with G7, which must fail and not hang, and with about 2,000 runs on a correct build.
