Card: A-6c-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent (Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor any commit of the branch
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: c008d13da6b817ceef544671fc8a08a1b6825f14
Mutants: the card's 14: SYNC-IGNORES-FAILED-MAKING -> wal_sync_ends_after_failed_making, wal_sync_beside_failed_making 47.1 % | LOOK-BEFORE-THE-SYNC -> the same two, 35.5 % | LOOK-AFTER-DURABLE -> the same two, 49.1 % | LOOK-AT-THE-STOP -> wal_sync_beside_failed_making 5.5 % | G20 FAILED-SYNC-LEAVES-SYNCING-CLEAR -> wal_failed_sync_is_final, wal_stop_wakes_sync 2.8 % | G23 FAILED-SYNC-DIR-NOT-KEPT -> wal_creation_entry_lost 16.8 %, wal_sync_ends_after_failed_making | G16 REFUSAL-WAKES-NOBODY -> wal_refusal_wakes_room 13.5 % | G22 PANIC-KEEPS-ROOM -> wal_next_ts_panics | G10 STOP-CHECKED-ONCE-PER-FLIGHT, G11 SYNC-STOP-UNREAD, G13 LAST-STOP-WINS -> wal_stop_between_steps | G12 SYNCING-CLEARED-FIRST -> wal_one_sync_at_a_time | G14 FIRST-LSN-AT-THE-HOP -> wal_first_chunk_hops | G15 SNAPSHOT-IN-TWO-ENTRIES -> wal_snapshot_one_point | the gate's own: O1 POISONED-HANDLES-PASS, O2 LOOK-FAILS-QUIETLY -> wal_sync_ends_after_failed_making | O4 LOOK-BEFORE-THE-LAST-SYNC -> both F1 tests, 33.9 % | O5 FAILED-KEPT-FOR-SYNC-ALL-ONLY -> wal_creation_entry_lost 16.8 %, wal_sync_ends_after_failed_making | O6 FAILED-KEPT-AFTER-THE-LOCK -> wal_creation_entry_lost 9.7 %, wal_stop_wakes_sync 8.5 %, wal_sync_beside_failed_making 6.6 % | O7 SYNC-MOVES-NO-EPOCH -> t_ack_prefix 1.3 %, wal_ack_room 0.7 % | O8 DURABLE-TO-WRITTEN-AT-THE-END -> wal_sync_counts_its_start, t_ack_prefix 56.2 % | O10 LOOK-ONLY-AT-MADE-SEGMENTS -> both F1 tests, 47.1 % | O3 LOOK-FAILS-AND-CLEARS-SYNCING -> equivalent (below) | O9 HANDLES-NEVER-DROPPED -> UNCAUGHT, cost only (NIT) | earlier programs run again: G1, G3, G4, G7, G9, G24 and eleven of A-6c's 38 (WRITTEN-GOES-BACK, ROOM-MOVES-NO-EPOCH, STOP-AFTER-WAKE, ROOM-BACK-AT-EACH-WRITE, ENSURED-DROPPED-TOO-FAR, CREATION-TRIED-AGAIN, STOP-NO-WAKE, WAIT-WITHOUT-RETEST in commit, TWO-SYNCS, SYNC-OWN-SEGMENTS-ONLY, DURABLE-COUNTS-LATE-BYTES) -> caught | G5, G21 -> equivalent
Followups: A-6c-C-F1

## Verdict in brief

F1 is closed. The writer looks for a failed making after its last `sync_data` and before `durable` moves, in the hold of `handles` that waits out a running making, and neither reading nor any execution of this gate found an interleaving in which `durable_end` passes bytes the device does not hold, or in which a sync fails, hangs or leaves a waiter asleep without a fault. The ten F2 programs are pinned. The one follow-up is about the test disk, which does not yet model a rename; A-7c needs that.

## Gate run

`fresh-gate.sh` and `git-env.sh` of scaffold c9083254da67f7e534f9905a87cc4b89b7e225ec, extracted by a shallow `--no-local` clone. `fresh-gate: commit c008d13d...`, `fresh-gate: base c9083254da67f7e534f9905a87cc4b89b7e225ec`, `checks passed (5275 files hashed in 6.60 s)`. Every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Literal last line: `GATE EXIT=0`. The scaffold has since moved to f86dfc0d, which this run does not cover; the branch merges into it without a textual conflict, and nothing between the two touches `src/wal/` or the WAL tests.

## 1. The rule

**By reading.** A making holds `handles` from before its first `Env` call until its failure is in `failed`; a panic in it poisons `handles`, and the look returns that too. The look is taken after the last `sync_data` has returned.
- A making that has failed before the look, before the sync, during it or after its last `sync_data`, is seen.
- A making that runs at the look is waited for.
- A making that begins after the look can lose only what was not durable, and all of `[from, to)` was made durable by `sync_data`s that had returned.
- *Two makings*: `failed` is one field for all segments and is written once, since no making starts after it.
- *A sync over several segments*: one look after the last covers every one of them, since a failure is never cleared.
- *The first segment after a resume*: the case F1 describes; its failure stands in the same field.
- *The two holds* (`handles`, then `queue`): in between, `durable` is still the old value, `syncing` is still set, and `epoch` has not moved. A waiter that reads then sees a true, lower frontier and is woken by the move. What it cannot do is start a second sync.
- *Handles dropped before `durable` moves*: every byte below `to` is written, a flight not yet written starts at or above `to`, and only the one running sync reads a handle below it.

**By a judge of my own** (`gate_sync.rs`, in my notes; it shares no code with the card's double or with `gate_race.rs`). Each write is dirty, lost or safe. A failed sync loses what it covered either when it starts or when it returns, for every handle, and later syncs succeed. A name counts only once its `sync_dir` has. The oracle follows the records on the device from the resume point. Six scenarios: earlier bytes in this boot's first segment (two forms), earlier bytes in three segments, a flight that hops (two makings), four waiters over one segment never made, and a recycling rename beside a hop, run through a probe method added to my copy only, which records its failure in `failed` as A-7c is to do. Each with no fault and with `sync_all`, `sync_dir`, `sync_data`, `create`, `open`, `set_len` and `write_at` failing at an early call (up to the third); three placements of scheduling points; PCT 3, PCT 6 and Random; two seeds: 388,800 executions, 0 failures. Real threads with a panic or an error in each call: 16,200 runs, 0 failures. The judge has teeth: it reports false frontiers or false acks under SYNC-IGNORES-FAILED-MAKING, LOOK-BEFORE-THE-SYNC, LOOK-AFTER-DURABLE, LOOK-AT-THE-STOP, G20, O4, O6, O8 and O10.
- Two-thread searches meant to be exhaustive reached their cap of 100,000 executions without ending. No failure was found up to there; they prove nothing.

**`gate_race.rs`** at N of card A-6c's gate, in parts by placement of points: `g_prior_strict` and `g_prior_linux` at 300 (40 configurations each), `g_clean` at 1,000 (35), `g_faults` at 100 (300), `g_simenv` (1,320 acks, 5,280 power cuts), `g_std` at 100 (10,400 runs on real threads, panics among them; run on a test machine): 0 failures. `g_prior_strict` gave 10 failing configurations of 30 on ee1629ab.

## 2. The other direction

- The new error is returned only when a making has failed or panicked. That making's own thread stops the writer in any case, so no store that could go on is stopped. A failed `open` or `set_len`, which loses nothing, also ends the sync in an error; that is conservative and §12.4 asks for it ("whatever segment", "an error or a panic").
- On that path `syncing` stays set on purpose, and `StopOnDrop` sets the stop, moves `epoch` and wakes all in one hold. Every waiter reads the stop before anything else. No deadlock in any run.
- O3 clears `syncing` on that path. A second sync may then run, and ends at the same look: `failed` is never cleared. Equivalent for the frontier.
- A sync's end now waits for a making that runs, so an ack can be late by one making for each new segment, as the card's Cost says. No lock cycle: the holder of `handles` calls only the `Env`.

## 3. The double

- It is as hard as a disk that reports a failure once per file: a loss is per write, holds for every handle, and a sync that began before the loss does not bring it back.
- It has to be. I made it kinder in three ways. With a failed sync that loses nothing, `wal_sync_beside_failed_making` no longer catches SYNC-IGNORES-FAILED-MAKING (the single-thread test does), and G20 is caught by `wal_failed_sync_is_final` alone, by its count of `sync_data` calls, as the card foretold. With a sync that saves what another has lost, the 47.1 % falls to 11.6 % and LOOK-AT-THE-STOP passes every test. With a lost entry that comes back, G23 is still caught at 16.8 %, by the count of makings.
- The 22 older tests keep names, fixtures, seeds, bounds and assertions. `wal_writer.rs` only gains lines. In `wal_race.rs` the one changed call is `creation_fails`, which now takes `"sync_all"`, the operation it had built in; `acks` gains `durable_is_true`.
- They still test what they did: seventeen of the earlier programs were run again and are caught (table), and the implementer's log shows all 38.
- Bounds of the double: a segment's durable length is not modelled (A-6b's tests own `ensure_segment`), and a rename is not (A-6c-C-F1).

## 4. Pins near the floor

Failures in 1,000 executions, the test's own seed first:

| Program and test | Before this card | On this tip |
|---|---|---|
| LOOK-AT-THE-STOP, `wal_sync_beside_failed_making` | the test is new | 20 seeds: 55, then 37 to 65; 12 of the 20 are under 50 |
| G7, `wal_ack_room` | 10 seeds: 43, then 31 to 51 | 20 seeds: 49, then 29 to 48 |
| ROOM-BACK-AT-EACH-WRITE, `wal_ack_room` | 20 seeds: 46, then 28 to 47 | 10 seeds: 39, then 26 to 47 |

- Each is reliable at the 1,000 executions its test runs. No seed came near 0, and the seeds in the source are fixed.
- The last two are as strong as before: the changed double moved the sample, not the share.
- LOOK-AT-THE-STOP is over 5 % at the test's seed, so the orchestrator's ruling asks for nothing. Its mean over the seeds is about 4.9 %, so a later change that moves the schedule may show it just below 5 %. That would be the sample, not a weaker pin.
- The unchanged writer gave 0 failures in all sampled tests at 5 seeds.

## 5. G5 and G21

Still equivalent. G5: an error that is not the environment's now also reaches `guarded` from the look, when a panicking making has poisoned `handles`; that thread's own guard sets the stop. G21: the look's error passes through `guarded`, so the stop is set before `sync_ready` returns, and the retry reads it first. Both pass the card's tests and my judge, in its executions without panics.

## 6. Documents, scope, Acceptance

- The module docs agree with §12.4 and §13 step 1 as merged (S-STORE 7.33): the place of the look, the wait for a running making, "of whatever segment", the error returned. §12.4 names recycling renames too; the writer has none yet, and the docs name only makings. A-7c adds the words with the code.
- The header's exception for `append_as_is` is there and right: it takes the record's own ts and no hold of `order`.
- Three files changed, all in Touch only; in `writer.rs` only the docs, `sync_ready` and `syncable`. No new field, lock, public item or `Env` call; no `unsafe`, `unwrap`, `expect`, `panic!` or index expression.
- Acceptance on a fresh clone at the tip: line 1 exit 0 as one command, 604 tests in 55 results, no failure (run on a test machine, from a copy of the clone); lines 2 to 7 exit 0 (14 passed, 18 passed, 10 listed, writer, scope, driver); line 8 is the gate run above.

## Follow-ups

**A-6c-C-F1** (tests; before A-7c's step 6 merges, in A-7c itself). *The race tests' disk must know a rename.* `RaceEnv::rename` in `tests/wal_race.rs` renames in the `MemEnv` alone: the platter keeps the bytes, the unsynced writes and the durable entry under the old name, and the new name never becomes durable. The orchestrator's ruling has A-7c run `wal_sync_beside_failed_making` with a failing recycling rename. On this double that run would judge the wrong names. The platter's `rename` must move the segment's bytes and unsynced writes, take the old entry away and count the new one as created, so that a failed `sync_dir` loses it. The product needs nothing: with the failure recorded in `failed` under `handles`, my judge's recycling scenario had no failure.

## NITs

- NIT: nothing pins that a sync drops the handles below `to`'s segment (O9 passes every test). A regression would keep one file open for each 64 MiB of WAL. The behaviour is older than this card.

## Not run

The gate on scaffold f86dfc0d; Miri, sanitizers, wasm32 execution; 27 of A-6c's 38 programs and G2, G8, G17 to G19, G25 (the implementer's log has them caught); an exhaustive search of a sync beside a making; any time measurement.
