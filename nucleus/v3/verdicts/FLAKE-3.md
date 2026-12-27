Card: FLAKE-3
Class: tests
Card-gate: P (tests only: a tier S gate by a separate GLM session, OWNER DECISION 2026-12-01)
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: S (OWNER DECISION 2026-12-01: tests only, no src/ file in Touch)
Gate-model: zai-coding-plan/glm-5.4
Gate-session: ses_d4a2f2128ffeU9NgMuwmHFewrJ (OpenCode session, the review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3, whose orchestrator wrote the card; this session wrote neither the card nor a commit of it)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 9c0fe6971e8d9f02d0e9ccda6e3ede48b25785cb
Mutants: STOP-NOT-SET -> t_gated_xx001_poisons, every run (20/20 alone, 240/240 at 120 at a time: "the writer's stop") | PRE-WRITE-CHECK-MISSING -> t_gated_xx001_poisons, every run (20/20, 240/240: "a making in progress", the maker's write) | WRITE-PATH-NO-LOOK -> t_gated_xx001_poisons, every run (20/20, 240/240: the same row) | MAKING-AFTER-FAILED-MAKING -> t_gated_xx001_poisons, by chance (2/20 alone, 4/240 loaded: a making after a failed turn) | OWN-1-STOP-AFTER-MARK -> UNCAUGHT (20/20, 240/240 pass; the base's test too, 10/10 and 120/120; no rule broken) | OWN-2-SLOW-STOP -> UNCAUGHT (20/20, 240/240 pass; the base's test too, 10/10 and 120/120) | OWN-3-SECOND-STEP-AFTER-STOP-LATE-MARK -> t_gated_xx001_poisons by all_refused, every run (20/20, 240/240: "an append answers Ok(())"; the base's test 10/10, 120/120), not by rest_of_a_step
Followups: FLAKE-3-F1, FLAKE-3-F2

## Gate run

fresh-gate.sh run on a test machine by vm-gate, read from
`~/.cache/nv3-review/runlogs/vm-gate-FLAKE-3.out` (I did not run it; the
orchestrator did). `fresh-gate: commit 9c0fe6971e8d9f02d0e9ccda6e3ede48b25785cb`,
`base 4583ccc239db9af1807b48b91c04e4ee3506b2d1`, `checks passed (5565 files
hashed in 1.38 s)`. `STEP test`, `clippy`, `fmt`, `deny`, `wasm32`, `relbuild`,
`core-paths-selftest`, `api-surface-selftest` and `api-surface` each `EXIT=0`;
`STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. `run-tests:
187 of 187 ok in 327 s`, 201 result lines and none with a failure; among them
`nucleus-store/test/ckpt_wal: ok`, `wal_close: ok` and `ckpt_wal_race: ok`. The
literal last lines are `GATE EXIT=0` and `vm-rc=0`.

## Scope and Acceptance

`git diff 4583ccc2...HEAD --name-only` gives
`crates/nucleus-store/tests/ckpt_wal.rs` and
`crates/nucleus-store/tests/ckpt_support/disk.rs` (290 insertions, 20
deletions): the card's Touch only, nothing under `src/`, `docs/`, `scripts/`
or `tools/`. The worktree is clean at the tip. Acceptance lines 4 and 5, run
here without cargo: `ok: clean, and in scope` and `ok: no count of the calls
that ended after a failure`. Lines 1 to 3 are the official check's. Line 2
names 14 files; the first NIT says why there are 15.

The card's `Gate:` line reads `Gate: P (tests only: a tier S gate by a
separate GLM session, OWNER DECISION 2026-12-01)`. Both files are under
CORE_PATHS, and `merge-card.sh` accepts a tier-S verdict on such a path only
as the tests-only exception of OWNER DECISION 2026-12-01: a card that says
`Gate: P`, whose Touch only list holds no file under `src/`, and a merge that
changes nothing but files under `crates/<crate>/tests/` (A-4b-F1, A-4a-E-F1,
A-7a-F1 and A-4c0-T-F1 were so gated). This card meets it: its Touch only list
is the two test files above. The card said `Gate: S` when this was first
gated (8715f27049f5afd9e9d8a71a27e5f004386a39ff, kept on
card/v3-FLAKE-3-r2; `check_merge` refused that verdict for both files, as
under CORE_PATHS). The orchestrator corrected the line on 2026-12-26, and
this verdict's Card-gate line copies it.

## 1. Claim (a): may a write begin after the failure is noted and before the stop?

Yes, with no rule broken. In `writer.rs` the stop is one store under `queue`
in `StopOnDrop::drop`, which runs when the claimed write or sync has returned
its error: after the environment's call is over. The environment notes the
failure inside that call (`enter` pushes `Failed`, then returns). Between the
two, `q.stop` is `None`, every look passes (`look`, `check`), and nothing else
bars a WAL write: the thread beside that appends claims and writes flight
after flight. §12.4 "The stop" asks a look "immediately before each write" and
lets one that looked before the stop "finish that one step"; §9.2 item 5 says
the same of the mark. No rule bounds how long the window is. In the base the
failing thread does nothing in it but return, so it lasts a few instructions
unless that thread is preempted; under load that was enough for 4 to 77 writes
(the card's count).

No commit can be acknowledged wrongly in it. (i) `write_at` row: the failed
flight stays the unwritten front of `section.flights`, and `publish` moves
`written_end` over written front flights only, so neither frontier passes it.
The threads beside's records lie above it: no `On` or `Off` ack of theirs is
reached, and the stop returns them the error. A commit below it can be acked,
after a sync begun in the window whose bytes were written and synced without
an error, which is what I-ACK-PREFIX asks. (ii) `sync_data` row: `q.syncing`
is set before the failing call and is not cleared on the error path, so no
second sync begins and `durable_end` does not move; only what was durable
already acks. The test holds both: no `Note::Acked` after `at`, and the threads
beside answer 58030.

Two statements of the card, checked in the source. No environment call is made
under `queue` in `writer.rs` (`commit`, `charge` and `sync_ready` drop it
first; `usable`, `recycle_one` and `close_at` make theirs under `handles`), so
the probe, which takes `queue` from inside a call that may hold `handles`,
closes no ring. And `ensure_segment` is `open` (CreateNew), `set_len`,
`sync_all`, `sync_dir`, with nothing after: `rest_of_a_step`'s list.

One text is now behind the code and the test: §15.1's row for this test still
says the hook "sees no write, sync or rename on `wal/` ... after the failure"
(FLAKE-3-F1).

## 2. Is the new test at least as strong as the old one?

Kept as they were: no rename after the failure; after a failed turn no making;
the waiters answer 58030; `all_refused`; `check_log`. Added: no `Note::Acked`
after `at`; `writer().commit(0, On)` answers `Err(StoreError::Env(_))`; the
maker of a segment, held in its `sync_dir` until the store has stopped and
marked, begins nothing once let go; and the held pass, which forces the window
open instead of waiting for a preemption. Given up: the counts of what *ended*
after `at` (at most two writes, one sync, one of each making's calls), replaced
by a bound per thread on what was *begun* with the store stopped.

Nothing deterministic was lost. The old counts caught no mutant in every run
(the card's table: 0 of 10 alone for each of four) and failed on a correct
store. I looked for a fault they would have caught that the new assertions let
through and found one class only: a failing thread slow to set its stop. OWN-2
makes it 30 ms long, and the base's test passes it too (10/10 alone, 120/120
loaded). By the time the failure is noted, the threads beside have written all
they can and wait for the failed flight. The old bound caught the window only
when the appending thread had been starved during the 50 ms before the
failure, which is the old flake's own condition.

`rest_of_a_step` does not allow too much on this test's paths. From
`write_ready` a thread caught at the stop may begin a rest of `open`, `set_len`,
`sync_all`, `sync_dir` that ends in `sync_dir`, and then one write; from
`sync_ready`, one `sync_data`; nothing else, since the next look, at the top
of the next loop, refuses. It refuses a second write, a second sync, a sync
after a write and a making after a write. It also accepts a making's rest
followed by one `sync_data`, which no path of the writer makes; that is
harmless. Its refusals were not exercised: no mutant of mine is caught by it
alone. They are redundant with the making pass for any single fault, because
the mark follows the stop inside the failing call: a thread that began a
second step with the store stopped must also have passed a look at the mark,
and the making pass refuses that (PRE-WRITE-CHECK-MISSING and
WRITE-PATH-NO-LOOK: 260 of 260 each).

Calls noted "not stopped" are not counted at all, by design: in the window
there is no number of them that follows from the code. What is still asserted
is what the old test asserted of what ended after `at` (no rename, no making
after a failed turn), `check_log` at `at` and at the end, and the two answers
of 58030.

## 3. Hangs and failures by chance

No hang found; one wait is unbounded (FLAKE-3-F2).

- Held pass, `Barrier(3)`. The failing thread arrives after `Failed` is in the
  log. The two threads beside arrive in their first `write_at` after it, each
  certainly: the failing call (a `write_at`, a `sync_data`) holds no lock of
  the writer's, they hold none inside the hook, and each has a flight of its
  own to write. The failing thread then polls `fresh` every 10 ms and fails
  after `LONG` with a message.
- Making pass, `Barrier(2)`. `hold` returns only once the maker has arrived,
  in the next `sync_dir` after the failing call's own making, which a thread
  beside makes because its appends cross several segments; so the test
  thread's `meet.wait()` finds its partner there already. `hold`'s own wait on
  `arrived` fails after `LONG`.
- The channel: `hold` keeps the sender, so `answer` never sees a disconnect; it
  times out with a message.
- A hook never reached: a failure that does not fire fails first at
  `work.commit(true).unwrap_err()`.
- A panicking thread. The failing thread panicking after the barrier unwinds
  through `StopOnDrop`, whose stop wakes the threads beside: they answer and
  end. A thread beside that died before its first write would leave the failing
  thread at the barrier until `tools/run_tests.py` kills the binary, after
  `HARD_S = 3600` s. The card's "every wait that could end without its event
  fails after `LONG`" is not true of the Barrier waits.
- By chance: none in 1,000 runs of the tip at 256 at a time on 4 cores (0
  failures, 0 timeouts). A run alone took 0.8 s; the slowest of the 1,000
  22.0 s, 234 of them over 15 s, against `LONG` = 60 s. That is one machine
  under one load, not a bound.

## 4. `enter()`: the probe asked with nothing held

The probe is asked before the log is taken, by the thread of the call, and the
note is pushed after the probe. So a note may lie after another thread's
`Failed` though its call began before it. The note's place is used three ways.

1. `late` and the failing thread's check collect the notes after `at` that say
   "stopped". Those are after `at` in truth too: the probe answered "stopped"
   only once the stop or the mark was set, and both come after `Failed` was
   pushed.
2. The maker's "began nothing after `at`": its `sync_dir`'s note was pushed
   before its hook ran.
3. `fresh` counts the notes of writes "not stopped" after `Failed`. It may
   count one whose probe ran before `Failed` and whose note came after: at
   most one per thread beside, and in the held pass those two park at the
   barrier after their note. `MORE` is 4.

No assertion takes the order of the notes as the order of events. `check_log`
ignores `Began`. A sync's `from` is now the index of its note, and a write is
covered only if it was logged before that, which is still "before the sync
began".

The correction in 9c0fe697 is right: asked under the log's guard, the probe
would hold the log of every thread while it waited for `queue`.

## 5. The other users of `ckpt_support/disk.rs`

Nothing changes for a test that calls neither `begins` nor `after_failure`.
In `enter` the probe is cloned only if `begins` was called; `after_failure`
is `None` unless it was set, and the log's guard is then dropped a little
earlier than before, with nothing else different. `Known::step` and
`Crash::happened` ignore `Op::Note`; `again` builds a default `Log`. Only
`ckpt_wal.rs` calls either method (a grep over `tests/`). There are 15 other
files with `mod ckpt_support`, not 14; the official check ran them all.

## 6. The card's words

- "3,000 runs at 256 at a time: 3,000 pass": 1,000 run here, 1,000 pass.
- "the other 14 files that use ckpt_support": 15. The first NIT.
- "Every wait that could end without its event fails after `LONG`": not the
  Barrier waits.
- "the failing call holds `handles`, so nothing can be written beside it" (the
  making rows and the step 6 rows): true of this test, because the threads
  beside are spawned inside the failing call. A thread that had left `usable`
  with its file could still end its one write beside a failed making, which
  §12.4 allows.
- "The orchestrator accepted this on 2026-12-26": not mine to check.
- `Class: tests`: the README's list and 59 other cards say `test`.

## Mutants (run on a test machine, one job, `ckpt_wal` alone)

Each: the edit applied to a copy, the binary built (4 to 6 s),
`t_gated_xx001_poisons` 20 times alone and 240 times at 120 at a time, the edit
undone. The four files' hashes were the tip's again at the end, and the run
ended with `vm-rc=0`. For my three the base's `ckpt_wal.rs` was built on the
same mutated source and run 10 times alone and 120 times at 120 at a time.

| Mutant | New test | Base's test | By |
| --- | --- | --- | --- |
| STOP-NOT-SET (`StopOnDrop` sets no stop) | 20/20, 240/240 fail | not run | "write_at, step 6: false: the writer's stop" |
| PRE-WRITE-CHECK-MISSING (no look before `write_at`) | 20/20, 240/240 fail | not run | "write_at, step 6: false, a making in progress: ... write_at*(ThreadId)": the maker's write |
| WRITE-PATH-NO-LOOK (five looks) | 20/20, 240/240 fail | not run | the same row |
| MAKING-AFTER-FAILED-MAKING (`usable` skips `h.check()`) | 2/20, 4/240 fail | not run | "set_len, step 6: false: ... FAILED set_len(T) sync_all(T) sync_dir(T) write_at(T) ...": a making after a failed turn |
| OWN-1-STOP-AFTER-MARK (`StopOnDrop` silent; `wake` sets a stop with an environment's error) | 20/20, 240/240 pass | 10/10, 120/120 pass | UNCAUGHT |
| OWN-2-SLOW-STOP (`StopOnDrop` sleeps 30 ms first) | 20/20, 240/240 pass | 10/10, 120/120 pass | UNCAUGHT |
| OWN-3-SECOND-STEP-AFTER-STOP-LATE-MARK (the look at the top of the write loop, `commit`'s wait and `charge`'s two gone; the mark 30 ms late) | 20/20, 240/240 fail | 10/10, 120/120 fail | "write_at, step 6: false: an append answers Ok(())": `all_refused`, at the first row |

- In every run: STOP-NOT-SET, PRE-WRITE-CHECK-MISSING, WRITE-PATH-NO-LOOK and
  OWN-3.
- By chance: MAKING-AFTER-FAILED-MAKING, in the new test as in the old (the
  card says so).
- Not at all: OWN-1, which breaks no rule. Between the failure and the mark
  the threads beside may still begin calls; after it the mark refuses all the
  stop would; and the stop is set with the environment's error before the
  failing call returns, so "the writer's stop" holds. The test cannot tell
  when the stop was set, only that it is set, with that error, by then. And
  OWN-2, which no rule bounds and which the base's bounds did not catch
  either (2 above).
- OWN-3 does not show `rest_of_a_step` at work. `charge` without its look
  admits a record after the stop, `all_refused` refuses that in the first row,
  and the bound per thread is never read.

## NIT

- NIT: card and Acceptance line 2, "the other 14 files that use
  ckpt_support": there are 15; `wal_close.rs` is left out.
- NIT: card, `Class: tests`: the README's list and 59 other cards say `test`.
  `merge-card.sh` refuses a verdict whose Class differs from the card's, so
  this file says `tests`; if the card's word is corrected, this line must be
  too.
- NIT: card, "so nothing can be written beside it": true of this test only
  (6).
- NIT: card, "Every wait that could end without its event fails after `LONG`":
  the Barrier waits cannot (FLAKE-3-F2).
- NIT: `rest_of_a_step` also accepts a making's rest and one `sync_data`; no
  path of the writer makes that.
- NIT: ckpt_wal.rs, "The failing thread began nothing": the assertion sees
  the calls noted with the store stopped only. A call the failing thread began
  between the failure and its own stop would be noted "not stopped" and not
  counted; the writer makes none, so what the assertion refuses is a later
  call of `all_refused`'s that still acted.
- NIT: `fresh`'s "noted after the failure" is the exact word; a note is not
  the moment its call began (4).

## Follow-ups

### FLAKE-3-F1 (PRE-RELEASE): S-STORE §15.1's row for `t_gated_xx001_poisons` is to judge by the stop, as the test does

The row (§15.1, the A-7c line of the WAL variant on the store) says "a write
hook sees no write, sync or rename on `wal/` and no data-file write after the
failure". From this card on the test counts no call begun between the failure
and the stop, which §12.4 "The stop" allows and which the base's bound could
not hold. The rule sections (§9.2 item 5, §12.4) and the code agree; the row's
wording is what is left behind, and a tests-only card cannot touch `docs/`. A
spec card is to reword the row to what the test asserts: no rename, no
acknowledged commit, no making after a failed turn, and nothing begun once its
thread could see the writer's stop or the mark, but the rest of one step. Not
FIX-NOW: no result depends on the row.

### FLAKE-3-F2 (PRE-RELEASE): the Barrier waits of `t_gated_xx001_poisons` are to fail after `LONG`

`meet.wait()` has no time bound: in the held pass on the two threads beside
(inside their first `write_at`) and on the failing thread (in
`after_failure`); in the making pass on the maker and on the test thread. If a
thread beside ever returns before its first write, by a fault in the writer or
a panic on that thread, the failing thread waits for it until
`tools/run_tests.py` kills the binary after `HARD_S = 3600` s; the gate turns
red an hour late, with the runner's "died by signal" line and no assertion
named. Today each waiter comes (3). Replace the barrier by the file's channel
pattern (`answer` fails after `LONG` with a message) or a timed wait, in both
passes. Not FIX-NOW: no fault is known that keeps a waiter away.

## Not checked

- I did not run `fresh-gate.sh` or `gate.sh`; the official check is the
  orchestrator's, and I read its output.
- The author's MARK-NOT-SET, WRITER-NEVER-REFUSED, ACK-AFTER-STOP and
  SYNC-IGNORES-FAILED-MAKING were not run again, nor the other binaries beside
  the mutants, nor the other 15 users of `ckpt_support` against the mutants
  (the official check ran them at the tip).
- The base's test was not run on the unmutated source; its own failure rate is
  the author's.
- Clippy and fmt: the official check's lines only.
- Memory (the card's note on the OOM killer): UNMEASURED here.
- Whether another test owns the look at the top of the write loop (a hop's
  second write after the stop) was not searched.
- The machine's timings are one machine under one load.
