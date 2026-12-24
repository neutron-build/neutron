Card: A-6c-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent (Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 0c4f759b94fb5afd93a717848aba270e1546f1a6
Mutants: in an out-of-tree `git archive` copy, each anchor asserted unique, each reverted. Card: 1 SEAL-STALE-HEAD -> t_wal_chain_crash_batches (Splice at 200, first round) | 2 ACK-OVER-HOLE -> t_wal_chain_crash_batches, also with the report table removed | 3 SYNC-OWN-SEGMENTS-ONLY -> t_wal_chain_crash_batches (resumed), wal_model, wal_op_order, a_failed_call_moves_nothing | 4 SEGMENT-NOT-MADE-DURABLE -> all six of wal_crash, wal_op_order | 5 APPEND-SECTION-IO, two forms -> t_append_section_leaf | 6 RECYCLE-TARGET-LOW OWN3 -> t_wal_start | 8 TRACKER-NEVER-LEAVES -> t_append_section_leaf | 9 WRITER-ERR-RETRY = APPEND-ERR-RETRY -> a_failed_call_moves_nothing; wal_walk hangs. A-6b's: SEG-TAIL-SHORT -> wal_append_tails, all of wal_crash, t_append_section_leaf | PREV-HOP-WRONG a, b -> t_wal_chain_crash and _batches (Splice), wal_append_tails | SEG-ACK-BEFORE-DURABLE a, b -> t_seg_ack_durable, wal_op_order | SEG-LEN-NOT-DURABLE -> t_seg_ack_durable, wal_op_order. Appender's moves before the Ok: s1 pos, s5 durable -> a_failed_call_moves_nothing, wal_append_errors | s3 head -> a_failed_call_moves_nothing. Gate's: g1 SYNC-FIRST-SEGMENT-ONLY, g2 SYNC-LAST-SEGMENT-ONLY, g4 HOP-END-NOT-WRITTEN -> t_wal_chain_crash_batches and others | g5 HOP-END-WRITTEN-LAST -> wal_op_order, t_seg_ack_durable | g10 RESUME-DURABLE-AT-THE-END -> wal_op_order, wal_model | g13 ENSURED-FORGOTTEN-AT-EACH-SYNC -> wal_commit_modes (A-6c's) | g18 ENV-LOOK-IN-THE-SECTION, g20 TWO-ENTRIES -> t_append_section_leaf | test side: l1, l2, l3 -> t_wal_chain_crash_batches, l4 no power cut -> t_wal_chain_crash, t0 -> t_append_section_leaf | g9 AS-IS-KEEPS-THE-SET passes, harmless (section 5) | UNCAUGHT: g14 PUBLISH-LOCKS-QUEUE-IN-THE-SECTION, g15 CLAIM-LOOKS-AT-THE-STOP-IN-THE-SECTION (A-6c-B-F1)
Followups: A-6c-B-F1, A-6c-B-F2

## Verdict in brief

One implementation of the log is left, and `Appender` over it does to its `Env` what the old one did, call for call and byte for byte, also with a failure at every call. The crash test and the tracker test judge what the card asks of them. Two follow-ups, neither blocking: the tracker looks only inside reservations, and nothing but a comment keeps store code off the driver.

## Gate run

`fresh-gate.sh` and `git-env.sh` of scaffold 097efb725054d0f55b31e291cf28854c48e211fc, extracted by a shallow `--no-local` clone. `fresh-gate: commit 0c4f759b94fb5afd93a717848aba270e1546f1a6`, `fresh-gate: base 097efb725054d0f55b31e291cf28854c48e211fc`, `fresh-gate: checks passed (5275 files hashed in 14.20 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`. Every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`; 119 of 119 test binaries ok. Stderr held one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`. The scaffold moved to dd2cf732 afterwards (C-4-0 cards; none of this card's files under `src/wal`, nor `wal_crash.rs`); the run is not repeated on it.

## 1. The re-expressed `Appender`

- **Old against new.** The base's `append.rs`, compiled beside the new one, over a recording `Env`: random segment sizes (212 to 4096), boots, resume points (creating, mid-segment, short tails, near `u64::MAX`, `durable_end` up to several segments below), files present, absent, short or long, and streams of `Commit`, `Chunk`, `CommitMarker`, refusals and syncs. Each stream ran clean and then with a failure at **every** call, with the call not done, done but reported failed, and, for a write, half done. Compared after each step: the result, position, `written_end`, `durable_end`, head, and the count of calls; at the end: the whole log with its bytes, handle closes included, and every file. 24,000 cases at five seeds, 380,327 runs with a failure. No difference but the stated one.
- **The stated change.** The old head moved to a hop's `SegmentEnd` once that was written, while `position()` stayed at the `SegmentEnd`'s start: a pair that described no point of the stream. The new one keeps head and position together at the last `Ok`. In every differing run the old head was (position, the `SegmentEnd`'s crc) and the new one the head before the call. Right. Nobody relies on the old: the readers of `Appender::chain_head` are `wal_walk.rs` alone, and A-7d takes its head from the walk (`Walk::chain_head`). A-6c-C's draft does not name it.
- **Smaller differences, all acceptable.** An `Invalid`'s text says "WAL writer". A panic in the `Env`, which the old one survived unlatched, now stops it (3,051 panics placed: each later `sync` returned "a WAL write or sync was abandoned", no `Env` call followed, nothing had moved). `E::File: Send + Sync` is new, as the card says.
- `Resume` and `Appended` are byte-identical.

## 2. `append_as_is`

- **Reach.** It is `pub(crate)`, and `Appender` owns its `Writer` and lends it to nobody, so no other crate can mix the two. Inside the crate, where A-6d, A-7c and A-7d write, only its doc forbids the call; and `Appender` itself is public and looks like a store's append. A-6c-B-F2.
- **Mixed with `append_commit`.** It breaks the two invariants it says it breaks, seen in a scratch unit test: after an as-is `Commit` at ts 100, `append_commit` accepted ts 50, and `ts_hi`, which a checkpoint takes as `ts_ckpt_hi`, read 50; an as-is `Chunk` was in no open-chunk set, so a replay start would not cover it and `append_commit` refused its marker; an as-is `Chunk` was taken after its transaction's marker. It breaks no other: over 500 mixed appends under a `W_buf` of 700 the chain head, both frontiers and the returned room were right.

## 3. The crash test

- **Oracle.** Expected records, places and reports come from `fixture_f`, `oracle_stream` and `oracle_place`, which call nothing of the writer. The writer's returned `lsn`s are used in mode C only, looked up in the oracle.
- **In flight and out of order.** Yes. The `Env` log of the life shows it: the second's `write_at` is entered, inside it the third and fourth are written and a `sync_data` runs, and only then do the second's bytes reach the file. In the resumed variant the hole is twice the `SegmentEnd` of a hop, with the third and fourth already in the next segment.
- **What it sees.** A splice (`Splice` at the first no-crash round), an ack over a hole, a segment not synced. The ack over a hole is also caught by the walk alone, with the table of expected reports taken out of the test. A sync of only the first or only the last segment is caught too.
- **Non-vacuity.** Strong enough. Dropping the inner sync, moving the hook or not writing the third and fourth early each fails; the P0 count is the one that matters, since a P0 cut keeps nothing unsynced. One thing the new test does not see by itself: with the power cut taken out of the shared round it passes, since a process crash inside the hole leaves the same picture. `t_wal_chain_crash`'s own assertion fails then (l4), so the round is guarded.
- **What it does not judge**, and does not claim: bytes written during a sync, a failed sync, a bounded buffer, a second boot over the records left behind the hole (A-7d, A-7f).

## 4. The tracker test

- **0 is right on every path.** `reserve` has no call in it. Measured with a variant of the test in which the `Env` too looks whether its caller is inside: 1, 4 and 8 threads, `W_buf` of 309, 700 and unbounded, 400 appends a thread with hops, `On` and `Off` commits that wait, snapshots: 0 sync-layer calls and 0 `Env` calls inside, in appends that wrote others' flights for room as well (up to 232 of a thread's 400).
- **What it misses.** (a) Every entry that is not a reservation: the claim in `write_ready`, `publish`, `position`, `snapshot`. The gate's g14 and g15 take `queue` inside `section` there, and `wal_leaf`, `wal_writer` and `wal_race` all pass: A-6c-B-F1. (b) A primitive used past the sync layer (`std::sync`, `std::thread`): rule F2 forbids it, A-6c's Acceptance grep looked for it once, and I looked again: none. (c) A guard's release and a primitive's construction, which block nobody.
- The helper thread is sound: its notice cannot come before the wait has given the mutex up, and a spurious return still counts one call.

## 5. Mutants

The list is in the header. SEAL-STALE-HEAD and ACK-OVER-HOLE are caught by `t_wal_chain_crash_batches` alone among the serial suites, as the card says. PREV-HOP-WRONG, SEG-TAIL-SHORT, SEG-ACK-BEFORE-DURABLE, SEG-LEN-NOT-DURABLE, SYNC-OWN-SEGMENTS-ONLY and APPEND-ERR-RETRY are still caught by the tests A-6b names. APPEND-ERR-RETRY makes `wal_append_errors` hang, as the card says; the new unit test now fails it at once, which is a gain.
g13 makes the append position's segment usable again after each sync: `wal_op_order`, which the card calls the proof that the `Env` order did not move, passes it. A-6c's `wal_commit_modes` and my comparison catch it.
g9 (the open-chunk set kept by `append_as_is`) passes everything: the set of a driver is read by nobody.

## 6. Scope and Acceptance

Four files, all in Touch only; `writer.rs` gains one function and its doc; `wal_crash.rs`'s five tests keep their text (one module doc line changes); `wal_walk.rs`, `wal_codec.rs`, `wal_writer.rs`, `wal_race.rs`, `wal_common/` unedited. The three commits equal ee1629ab..4ceeda57 by `git range-diff`. Acceptance 5 and 6 run by hand: pass. 1 is in the fresh gate; 2 and 3 (`1 passed`, `6 passed`) seen in the pristine run of the mutant tree; 7 is the fresh gate.
The six judgment calls: accepted. `a_failed_call_moves_nothing` catches a head moved before the `Ok` (s3), which `wal_walk` passes.

## Follow-ups

**A-6c-B-F1** (tests only; before A-7c merges, which edits these paths and owns the full form of `t_append_section_leaf`). *The tracker looks only inside reservations.* §12.4 makes the section a leaf for every entry, and the writer's module doc says so. Count over the claim, `publish`, `position` and `snapshot` too: the test's own last `commit`, a `snapshot`, and a run with `W_buf` 309, each with 0 calls inside, and an `Env` that looks at the flag. Mutants: `queue` taken inside `section` in `publish` (g14) and in the claim (g15). The product is right today.

**A-6c-B-F2** (before A-6d, A-7c and A-7d add store code to the crate; A-6c-C edits the module doc and can take the sentence). *Nothing but a comment keeps a store off the driver.* (a) `writer.rs`'s module doc still says that `append_commit` "is the only way to append either"; it must name `append_as_is` as the exception. (b) Those cards' Acceptance should hold a line that `append_as_is` is called in `wal/append.rs` only and that no file under `src/` but that one names `Appender`.

## Not run

The gate on scaffold dd2cf732; Miri, sanitizers, wasm32 execution; Acceptance 4 as a line of its own; the walk over a mixed stream; the card's mutant 7 and most of the implementer's per-call tracker mutants (T0 was run).
