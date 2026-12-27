Card: A-7d-W2
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch; it judged S-OMEGA-5, S-OMEGA-6 and A-7d-W1, and wrote A-7d-W1-F1, which this card closes
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 74b8524a5bd9ea7ac5329bdf0d77ece5bd476ed3
Mutants: 23 run: 7 of the author's, all caught; the gate's own 16: 9 caught, 7 survive (six in A-7d-W2-F2 and F3, one harmless)
Followups: A-7d-W2-F1, A-7d-W2-F2, A-7d-W2-F3

## Verdict in brief
**The second round.** The gate's own runs, measurements and mutants below were made on a1c10625. The first official check there was red, for one line of a test file: libtest printed the message of `look_time.rs`'s `#[ignore = "..."]` behind its result line, which `tools/run_tests.py` wants as the last one. The verdict was REWORK for that line (dc2232a5, on card/v3-A-7d-W2-r2). The tip judged now, 74b8524a, is a commit of the orchestrator directly on a1c10625; its diff was read: the message has become a comment, in `look_time.rs` only, with nothing in `src/`. So what was found on a1c10625 holds for it.

No open of a sound store was refused, a `Close` never stood where it promises too much, and no silent loss was one that S-STORE's rule names. No fault was found in what `src/` answers. The crafted bytes of the card's time limit are not the worst ones: a denser layout costs 1.4 times as much. Six things that `src/` does right are held by no test. The card's sha256 begins ac10022d, as given. Judged: a58824e1..74b8524a, four commits, 31 files, all in Touch.

## 1. A false refusal
The gate's own harness (gate of A-7d-E, with its own disk that reads every record it is given) got clean closes, closes with a failed or last call in them, and values filled with what the WAL's files held at one of the last five opens, at their very place or from anywhere.
- 2,000 stores, 20,000 lives of one to three threads: 528,594 commits (`on`, `off` and never waited for), 55,232 chunks replayed, 17,095 checkpoints with recycling, 22,232 power cuts, 22,098 kills, 24,329 opens cut or failed, 5,876 clean closes, 957 closes that failed, 178,504 values with old bytes, 30,762 of them at their place. 3,034 opens met other bytes at their end, 4,014 a `Close`; 701 whole records lay behind an end. **0 refusals, 0 wrong states.**
- Every fourth call of an open failed or was its last, 6 stores, then every twelfth, 11 stores, 7 of them closed cleanly before; four ways on, and a second open cut as well: 0 wrong. A twelfth store, the largest, ran out of time and says nothing.
- By reading: an older life's record claims no more than its own valid end, and no later end lies below that; a newer life writes only after the old tail is zeroed and synced.
- An earlier run of 1,200 other stores had 65 reds, the harness's fault: a read error in the look was told in `Report::unread_wal`, where the harness did not look yet. With that put right the same seeds gave 0 wrong in 12,000 lives.

## 2. What `Close` promises
- *A synced commit is lost already.* After any failed call the close answers with the error, 5,228 times, and no `Close` was found. A loss that nobody has noticed does not stop a close, and cannot: `durable_end` is what the syncs said. Such a `Close` is a witness for it, as S-STORE 12.2 says.
- *After a later life.* At each crash, on the device and as the process saw it, no whole record of the same or a newer boot lay behind a whole `Close`; after each open that succeeded no `Close` was on the device; each `Close` told to a caller was on the device, at the append position.

## 3. The 28 % that stay silent
800,000 damages of the author's kinds on 100,000 other stores: 105,904 lost an acked commit behind the flip, 76,631 named, **29,273 silent (27.6 %)**. For each the gate compared every record of the undamaged WAL with what was left:

| Why it is silent | Number | Share |
|---|---|---|
| Later records existed, at least one of them a witness, and the same damage took them all (12,719 of them had a `Close`) | 20,140 | 69 % |
| Later records stand, but each was sealed before the lost commit's sync, and none was written after it | 4,004 | 14 % |
| The lost record was the last one | 2,577 | 9 % |
| Later records existed, none sealed after the sync, and all are gone | 2,552 | 9 % |
| A record sealed after the ack stands and claims too little | 0 | |
| A witness stands where the look comes | 0 | |
| A witness stands further on, behind a break | 0 | |

So **no kind should have been named**: all four are "What it does not prove" of 14 step 3a. The first is large because two of the six damages take a whole file of 1,024 bytes, often with the whole tail: 18,086 of the 20,140 are a lost file or another file's bytes. In real use, with segments of 64 MiB and damage of sectors, the share says nothing.

## 4. The bound on the CRC work
**There is a worse input.** The author's headers stand every 20 bytes, where few could be witnesses, or every 41, where all could. Every 24 bytes all can: a header's stamp falls on the next one's `crc` field, which is free, and its boot id on the next one's `lsn`. Then both searches take 2.8 million candidates a segment. Release, two segments of 64 MiB, same machine and hour (AMD EPYC, load about 1):

| | Time |
|---|---|
| author's worst, two runs | 1.61 s, 1.66 s |
| every 24 bytes, random `len`, three runs | 2.22 s, 2.30 s, 2.34 s |
| `lsn` alone every 8 bytes, no key (author's, every 20: 0.09 s) | 0.22 s of 0.5 s |

Here it is inside the 3 s. On the author's slower machine, where their worst took 2.75 s, the same factor gives about 3.8 s: a calculation, not a measurement. The time also grows faster than the segment, since a batch's ends spread over a quarter of it: one segment of 256 MiB took 5.4 to 5.7 s, one of 512 MiB 11.8 to 14.1 s, and `create` takes sizes up to 4 GiB. It stays bounded, needs the file's key, and loses no data: F1.

Every place round every seam of the reads was tried, 7,221 witnesses of five lengths, further segments included: all found, and none with a bit flipped or a claim of the end alone.

## 5. Older tests
All changes were read; none is weaker.
- `recover_crash`, "damage made the WAL longer": right. Zeros can complete a torn last record that ends in zeros; it is the writer's own and nobody was told of it. The new assertion allows that one record, for zeros alone, and nothing else.
- `coverage`, `short_segments`, `the_proof_of_a_fall_back`: their records are synced one by one, so XX001 is what 14 step 3a asks. Each also asserts the old outcome with nothing left behind.
- `open_cut`, `open_refuse`: the commits that break off are `off`, which is what a crash can leave.
- `short > worlds / 10` became two bounds whose sum says as much.

## 6. Mutants
Run against ten test files, at the tests' own opt-level; the control passes. The author's: STAMP-IGNORED, STAMP-OLD-BOOT-COUNTS, CLOSE-OVER-NEWER-META, CLOSE-BOOT-UNCOUNTED, CLOSE-NOT-LAST, CLOSE-AS-PROOF, LOOK-INDEX-WRONG: caught. The gate's own, caught: STAMP-AT-END-COUNTS, NO-SECOND-SEARCH, CLOSE-NOT-SYNCED, CLOSE-BEFORE-SYNC, LATER-SEGMENT-ENDS, CLOSE-SEGMENT-UNSYNCED, INSIDE-A-RECORD-COUNTS, LEN-OVER-QUARTER, CLOSE-STAMP-ALL-ONES. Survive:
- PIECE-SEAM-LOST (a header over a seam of 64 KiB is not seen), UNREAD-NOT-IN-REPORT, ROOM-IS-THE-LIMIT, RECYCLE-AFTER-CLOSE: F2.
- FLOOR-IS-THE-METAS, BOOTS-SELECTED-ONLY: F3.
- BREAK-IN-RECORD-IGNORED also survives and is harmless: the index takes an unread piece for zeros, so such a record passes only if zeros are what stood there.

## 7. What ran
- **vm-gate**, fresh-gate.sh run on a test machine, on 74b8524a over a58824e1, started by the orchestrator, its output read by the gate (sha256 begins 1571d90a): GATE EXIT=0, 187 of 187 test binaries ok, every STEP EXIT=0, enforcement-tests SKIPPED (no change in scripts/ or tools/), vm-rc=0. The first round's, on a1c10625: GATE EXIT=1, 186 of 187, for the line above; no test had failed.
- The scope line gives "only the named files: ok". No `unwrap`, `expect`, `panic!`, `allow` or `unsafe` was added in `src/`.
- A-7d-W1-F1 is closed by `a_generator_is_a_device`.

## Not measured
A browser; the look from a cold disk; the time of a close; the author's other 30 mutants; the crafted case on the author's slower machine.

## Follow-ups
- **A-7d-W2-F1, PRE-RELEASE.** "The look's crafted case has a worse form: a header every 24 bytes, stamp 0 as the next one's `crc` field. Put it into `look_time` as the worst case. The first search need not compute a CRC: let it end at the first header that a witness could have, and make the search with every header then. The answer is the same and the work is halved (the gate tried it once: 1.34 s for 2.2 to 2.3 s, `wal_witness` green). Say in S-STORE for which segment sizes the 3 s hold, or make a batch's pass independent of the segment's size."
- **A-7d-W2-F2, PRE-RELEASE (tests).** "Four things have no test: a witness whose header lies over a seam of the 64 KiB reads, at each of its 56 places, in a stretch and in a later segment; an open whose look meets a read error has the stretch in `Report::unread_wal`; the look's room is the limit less what pass 1 has charged; `recycle_below` after a close is refused and renames nothing."
- **A-7d-W2-F3, FIX-NOW (tests, with A-7d-F, which builds on both).** "Two inputs of the look and the `Close` have no test through `pass1` or an open: the floor is the last accepted record's boot id and not the meta's, where the walk from an older meta ends in a newer life; and `Header::boots` has every intact copy's boot id, a misplaced one's and the older meta's too, and none of another file's."
