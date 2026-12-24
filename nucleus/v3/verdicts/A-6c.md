Card: A-6c
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent (Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 3dc9f375ed7616b8670b630c58d0197a2ecc1b44
Mutants: the card's 28 programs of 25 rows -> all caught, the sampled shares equal to the author's (TS-AFTER-APPEND, SEAL-STALE-HEAD (a) and CHUNK-TAKES-ORDER with the exhaustive tests on) | the author's 10 own -> all caught | the gate's 25: G1 WRITTEN-AT-CLAIM -> wal_frontiers_are_prefixes, t_ack_prefix 11.2 % | G2 DURABLE-BEFORE-LAST-SYNC -> t_ack_prefix 6.1 %, wal_ack_room 6.2 % | G3 NOTIFY-ONE -> t_ack_prefix 12.3 % | G4 PROGRESS-MOVES-NO-EPOCH -> wal_wake_commit 23.2 % | G7 ROOM-OF-THE-LAST-FLIGHT-ONLY -> wal_ack_room 4.3 % | G8 SYNC-SKIPS-A-PARTIAL-FIRST-SEGMENT -> wal_writer_errors, wal_ack_room 97.5 % | G9 HANDLES-DROPPED-TOO-FAR -> wal_commit_modes, wal_writer_errors | G17 CLAIM-THE-LAST -> wal_frontiers_are_prefixes and 5 race tests | G18 QUEUE-BEFORE-THE-WRITE -> wal_frontiers_are_prefixes, t_ack_prefix 17.2 % | G19 SYNC-TO-THE-POSITION-READ-LATE -> wal_sync_counts_its_start | G25 ON-ACK-53-BYTES-EARLY -> wal_commit_modes | G5 NON-ENV-ERROR-NO-STOP, G21 COMMIT-RETRIES-AFTER-A-SYNC-ERROR, G24 HOP-WRITTEN-AFTER-THE-RECORD -> equivalent (below) | UNCAUGHT by the card's tests: G6 SYNC-IGNORES-FAILED-MAKING (A-6c-F1), G10, G11, G12, G13, G14, G15, G16, G20, G22, G23 (A-6c-F2); of these the gate's own model catches G16, G20, G22, G23
Followups: A-6c-F1, A-6c-F2, A-6c-F3, A-6c-F4

## Verdict in brief

The writer does what §12.4 and §9.2 ask. On the tip, no execution, real-thread run or power cut of this gate gave a false ack, a lost wake-up or a lost record, on a disk where a failed sync reports as Linux reports it. One frontier can be false on a stricter disk, one that reports a sync's failure once per file and not once per handle: A-6c-F1. It touches only bytes an earlier boot wrote, needs a sync beside this boot's first write into the same segment, and has a one-line repair; it must land before A-7d resumes a writer. The other follow-ups are tests, an obligation on A-7c, and a spec sentence.

## Gate run

`fresh-gate.sh` and `git-env.sh` of scaffold caba5b8453a82cc3eb075ae6c18517274d4bf26b, extracted by a shallow `--no-local` clone; `fresh-gate: commit 3dc9f375...`, `fresh-gate: base caba5b8453a82cc3eb075ae6c18517274d4bf26b`, `checks passed (5219 files hashed in 4.02 s)`. Every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Literal last line: `GATE EXIT=0`. The scaffold moved to b861262c while this gate ran; the run is not repeated on it.

## 1. Durability

- **By reading.** The writer has no atomic: every shared field sits under one of four mutexes, so there is no memory order to weaken; what matters is the order of the steps. (a) `write_at` returns before `publish` marks the flight; the prefix is popped under `section`, and only its end reaches `written` under `queue`, with `max`. (b) `to` is `written`, read under `queue` with `syncing` set, before the first `sync_data`; `durable` takes `to` only after the last. (c) Both ends of `[from, to)` are covered, a hop's old segment included, since `from` is at or below the hop's `SegmentEnd`. (d) This boot writes only through `usable`, after `ensure_segment` has returned, so `sync_all` and `sync_dir` of the segment precede its bytes. (e) A failed or abandoned sync leaves `syncing` set, so no second sync can start, before the stop is set or after it. (f) A failed making is kept in `handles.failed` before `handles` is released; a panic in it poisons `handles`. E1 is closed for a making.
- **By model.** `gate_race.rs` (my own `Env` and oracle, on A-4c0's harness): a page cache, a platter and a directory of their own; a failed sync loses what it covered and a later one succeeds; a write into a segment whose entry or length is not durable is an error. At every ack, and at every look at the frontiers, A-6b's walk reads the platter (`On`, `durable_end`) or the file (`Off`, `written_end`). Five placements of scheduling points in the double: none at all; a yield everywhere; a lock everywhere (a yield lowers a PCT thread's priority, a lock does not); two mixed sets. PCT depth 3, PCT depth 6 and Random, for each.
  - No fault (three committers with a helper; chunks and a marker; refusals; an earlier boot's bytes; four committers; buffers of 4096 and 309): 48,000 executions at one seed and 31,500 at another, 0 failures. The first run was cut by my time limit after 16 of 35 configurations, the second is complete.
  - Faults (`write_at`, short `write_at`, `sync_data`, `sync_all`, `sync_dir`, both `open`s, `set_len`, at their first to third call): 225 configurations, 67,500 executions, 0 failures. After an error every later call of that thread returned an error.
  - Panics in every `Env` call and in `next_ts`: on real threads, since a task that unwinds across a yield makes `std::thread::panicking()` true for the model's other tasks and poisons their mutexes falsely. 10,400 runs, faults without a panic among them, 0 failures, none hung.
- **Power cuts.** The `Env` calls up to 1,350 sampled `On` acks, replayed on SimEnv, each cut under A-6b's four power modes and walked: 5,400 cuts, 0 losses.
- **The one gap, A-6c-F1.** On a disk that reports a failure once per file: 10 of the 30 runs of an earlier boot's bytes beside a `sync_all` that fails in the making gave a `durable_end` of 1324 over a platter that ends at 1024, in 2 to 27 of 300 executions. With one failure reported per open handle (Linux's `errseq`): 0 in 18,000.

## 2. The stop

- E1 and E2 are repaired; removing either repair fails a test.
- **E3: accepted.** An append admitted before the stop may draw a ts and reserve. `frontiers` never shows it: `written_end` moves only over written flights, and a flight claimed after the stop is dropped by the look before its first write. `snapshot` and `position` do show it (`ts_hi`, `marker_ts`, `position`), as *appended*, which is what their documentation says and what they show for any commit not yet written, stop or no stop. No reader may take either for committed; step 1, `commit(position, On)`, returns the stop, so a checkpoint that runs step 1 before it uses the snapshot cannot publish it. The module doc describes the behaviour as it is.
- No waiter sleeps for ever: the stop is set and `epoch` moved in one hold of `queue`, then all are woken. After a panic in `next_ts`, `order` is poisoned, the admitted room goes back, later commits and `snapshot` return `Poisoned`, and chunks, writes and syncs go on; nothing had been reserved.
- G5 is equivalent: an error that is not the environment's reaches `guarded` only from a mutex another thread's panic poisoned, or from a stop already set, and that thread sets the stop. G21: the stop is set before `sync_ready` returns, so the retry reads it. G24: a flight counts as written only when both its writes have returned.

## 3. Order and visibility

`next_ts`, the check against `ts_hi` and the reservation are one hold of `order`; ts order equalled LSN order in every execution above, and the exhaustive `t_wal_ts_order` agrees. An `Off` ack follows the return of every write below its end; the walk of the file confirmed each. A reservation is whole or absent: every refusal comes before the first change.

## 4. Room

`need` is the record and 53 bytes, what a flight holds is the record and 53 only for a hop, and the rest goes back once. At `w_buf` 309 a 256-byte record that hops is admitted only by an empty buffer, and is. After every clean run two records of the largest size still fitted. **Fairness:** none is promised. An append needing the whole buffer can be passed for as long as small ones keep it occupied; each pass needs a finished write, but their number has no bound (open point 3, A-7e's).

## 5. Progress and cost

Locks over I/O: only `handles`, over one `ensure_segment` or one `open`, as the card names. (Dropping old handles closes files under it too: NIT.) `n` committers cause from 1 to `n` syncs: four commits at once took 1 to 4 in the model. On real threads with a 200 µs sync (shared host; counts only): 2, 4, 8, 16 and 32 committers of 200 commits each made 369, 405, 411, 444 and 774 syncs. A warm single commit makes 2 allocations (117 bytes with an empty body), one `write_at` and one `sync_data`; encoding included.

## 6. Tests

- Exhaustive counts as stated: 34,992, 21,691, 22,158.
- **The two weak mutants, and the seeds.** Over 20 seeds of 1,000 executions, ROOM-MOVES-NO-EPOCH failed 28 to 51 (3.7 % at the test's seed) and ROOM-BACK-AT-EACH-WRITE 29 to 49 (4.6 %). No seed came near 0, so 1,000 executions are enough and a changed seed does not lose them. They stay under §15's 5 % share, which binds §15's mutants, not these.
- `wal_race`'s double copies the whole file at each sync, so a sync that succeeds after a failed one repairs the loss there. G20, a retried `sync_data`, therefore passes the card's tests, as E1 did. That is the most important hole in them: A-6c-F2.

## 7. Scope and form

Eleven files, all in Touch only; `lib.rs`, `segment.rs`, `place.rs`, `append.rs` doc lines only; `wal_walk.rs`, `wal_crash.rs`, `wal_codec.rs` unedited. No `unsafe`, `unwrap`, `expect`, `panic!` or index expression in `writer.rs` or `seal.rs`. Acceptance 4's diff and grep half and 7 to 9 run by hand: pass. The test and wasm32 lines are covered by the fresh gate, not run one by one, except `wal_race` (12 passed). Open point 4: S-GAMMA's text forbids a `Chunk` the epoch gate, the I-WAL-TS-ORDER section and any wait on the checkpoint. `queue` is none of these and is never held across a wait, so the author's reading holds, but for A-6c-F4.

## Follow-ups

**A-6c-F1** (tier R, gate P; before A-7d, and before A-7c takes a sync's result as proof). *A sync must not count a segment whose making failed beside it.* `sync_ready` takes its handle, and `handles` is released before `sync_data` runs. After a resume, `[durable_end, written_end)` lies in the append position's segment, which this boot has not made yet. If another thread's `ensure_segment` of it fails in `sync_all` in between, the `sync_data` that follows may succeed over what that call lost, `durable_end` rises to `to`, and until the stop is set `commit(valid end, On)`, §13's step 1, can return `Ok`. (The false `durable_end` was observed; the ack follows from the code and was not.) No commit of this boot can be acked by it, since this boot has no byte in that segment. Not reachable on Linux, where each open handle reports the failure; ENV-SYNCFAIL-1's contract (E7) promises less. Repair tried in scratch: after the last `sync_data`, before `durable` moves, `self.handles.lock()?.check()?`; the same runs then give 0. §12.4 should say it: a sync that ends after a making has failed proves nothing. Test: the interleaving above on a disk that loses what a failed sync covered; mutant G6.

**A-6c-F2** (tests only; before A-7c edits the waits and the stop). *Pins for the stop and the set.* A double whose failed sync loses its bytes, then: G20, a failed `sync_data` that leaves `syncing` clear (a second sync succeeds and `durable_end` is false); G23, a making that fails in `sync_dir` and is not kept; G16, a refused append that gives room back and wakes nobody (deadlock in 2 of 100); G22, a panic in `next_ts` that keeps its room; G10 and G11, the look at the stop between a hop's two writes and between two segments' syncs; G13, the first stop wins; G12, `syncing` cleared before `durable` moves; G14, `first_lsn` of a first `Chunk` that hops; G15, `snapshot` read in two entries (A-7c's `t_ckpt_pair_one_point` may take this one). The product is right in each.

**A-6c-F3** (an obligation on card A-7c, P; before its step 6 merges). *Step 6's `sync_dir` is E1 again.* `recycle_below` renames a segment to T and its `sync_dir("wal")` fails. Before the mark is made, a writer that hops into T runs `ensure_segment(T)`, whose own `sync_dir` may succeed: `StdEnv` opens the directory anew each time, so on Linux the failure is not reported twice. The writer then writes, syncs and acks a commit in a segment whose name is on no device. `Handles.failed` knows only the writer's own makings. The recycling must run under `handles`, or record its failure there before it releases anything. By reading, not run.

**A-6c-F4** (spec, next S-STORE card; before A-6d and A-7c are cut). *A `Chunk` in a full buffer can wait on the I-WAL-TS-ORDER section.* A commit is admitted to `W_buf` before it takes `order`. If the room a `Chunk` needs is held by commits that wait for `order`, the `Chunk` waits for whoever holds it, step 0 included, though §12.4 says that it waits on neither. No deadlock: step 0 waits for no `Chunk`, and `snapshot` holds `order` only for a copy. §12.4 should except a full buffer and forbid a holder of `order` to wait for a `Chunk` or for the WAL. By reading, not run.

## NITs

- NIT: `seal.rs`: two doc lines run past 100 columns.
- NIT: `Charge::drop`: under a poisoned `queue` it wakes nobody. No code under `queue` can panic, so it is unreachable.

## Not run

The gate on scaffold b861262c; Miri, sanitizers, wasm32 execution; throughput; Acceptance 1 to 6 as separate lines; a second boot after a failed sync (S-UPSILON's); the follow-ups F3 and F4 as programs.
