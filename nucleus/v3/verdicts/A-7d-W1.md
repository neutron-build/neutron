Card: A-7d-W1
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch; it judged S-OMEGA-5 and S-OMEGA-6, the design
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 2b5c6a28db021b7db3123d71e5377e13b07c1e59
Mutants: the card's 22 edits: 22 of 22 caught, each red in every test file its row names. The gate's own 19: 18 caught by the card's tests, one survives (STD-ANY-FILE, A-7d-W1-F1)
Followups: A-7d-W1-F1

## Verdict in brief
The bytes are those of S-STORE 7.42, no stamp says more than the device held, the truncation never moves the end, and the key is told nowhere. No fault was found in `src/`. The format can freeze on this commit. The card's sha256 begins 1c775830, as given. Judged: f23dbafb..2b5c6a28, one commit, 48 files, all in Touch.

## 1. Bytes
The gate's own encoder is in Python, written from S-STORE 2.1, 2.2, 12.2 and 12.3 and card A-6a's op table. Its SipHash-2-4 gives five of the authors' published vectors.
- 40,000 random records of kinds 1 to 4, 10,000 page 0s and 10,000 metas with random fields: the crate's bytes are the encoder's, every one. In 608 records the hash has a zero byte in the magic's half. 4,920 stamps stand at 2^32 - 2, the largest claim, and 17,420 distances are past it, all-ones.
- 40,000 hurt records: the crate's reader and the gate's agree on each; 476 were still whole.
- The golden values of page 0, of the meta's primary and replica copies and of the five records are the encoder's. The third meta value (0xB49564C8) was not computed by itself; the codec test compares it, and the random metas cover the layout.

## 2. The stamp
By reading: `admit` takes `durable_end` under the queue's lock before the place is reserved, for a hop's `SegmentEnd` as for the record; the value only grows, and only a sync that returned raises it.

By test, on the gate's disk, which reads each record of each WAL write by itself and walks the device's own bytes up to the stamped end:
- 20,000 runs of four real threads with commits `on` and `off`, chunks, lone writes and syncs, hops, recycling, and a failed act in 6,663: 2,076,504 records, 1,873,512 claims past the start, 0 false. 1,900,463 were also held against what the device had when the timestamp was drawn, before the seal: none is above it, and 623,154 equal it.
- 477,926 records in the whole lives below, with threads, checkpoints, crashes and later lives: 0 false.

The STOP rule is not met.

## 3. The truncation
600 streams with a last record hurt in one of nine ways (single bytes, the high bytes of `lsn`, a magic byte, payload, `len`, an older boot, another place, everything but the magic, another key) and up to three old segments behind. The truncation is cut at each act. Of the writes not yet synced the device keeps a prefix, a suffix, one byte, all but one byte, or a random choice of bytes. For a third of these the next truncation is cut too, the one after it ends, and a next life appends. 5,239,580 states: the end and the accepted records are the same in all, nothing of the old tail is left, and the next record goes where the old one stood. By reading, the magic is zeroed and synced first in every case, zeros included.

## 4. The key
- **Where from.** `Env::secret` in `ckpt.rs::draw_key` is the one source; there is no default in the trait and no fallback, so an `Env` for a browser cannot be built without one. The workspace has none yet. The one constant key in `src/` (`WalDir::PLAIN`) exists only under `test-hooks`. 40 files made with `StdEnv`: 40 keys, 2,562 of 5,120 bits set.
- **Told.** The errors, in both forms, and the reports of the runs on the gate's disk were searched for any four bytes of the key in a row, and the errors for the value of `key_check`: about 280,000 texts, none shows either. A report's debug form shows `key_check`'s value, which 2.1 allows. The gate's own opens never met a call for a secret.
- **Damaged.** Each of the five places is whole, or has its crc hurt, a bit of its key, a random key, a key of zeros, or another `key_check` under a fitting crc: all 7,776 combinations on 24 stores. The answer (meta, frontier, every entry, or the error and its text) is always that of the same places with a hurt crc. A refusal writes nothing, and one hurt place loses nothing.

## 5. Older tests
All changes were read; none is weaker. They are those the RESULT lists: 53 to 57, 212 to 228, 309 to 313 and what follows from them; `read_frame` takes the key; a flipped byte of `lsn` gives `Magic`, not `Crc`; `a_failed_act_gives_no_start` counts 7 acts for 5, which is stricter; `ckpt_wal`'s search bound is wider and its assertions are the same. `nucleus-env`'s tests gained rows and lost none. `recover_support`'s disk panics if a recovery asks for a secret.

## 6. Whole histories
A colleague's harness (gate of A-7d-E) at this tip, with the stamp check and the search for the key added:
- 1,500 stores, 15,000 lives of one to three threads, 396,606 commits, 12,688 checkpoints, 16,656 power cuts, 16,640 kills, 18,294 opens cut or failed: every acked commit is there at every open, 0 wrong.
- Every second call of an open cut or failed, on 8 stores, three ways on and a third open: 19,750 opens, 0 wrong.
- One commit larger than the pool, 300 opens; 400 stores that must be refused; real files, 100 opens and 17,971 commits: 0 wrong.

## 7. Mutants
The 22: `mutants not as named: 0`. The gate's own, run against `wal_key`, `wal_codec`, `wal_walk`, `wal_writer`, `wal_race`, `recover_scan`, `recover_crash`, `meta`, `open_store` and `open_refuse`; the control passes. Caught: MAGIC-THREE-BYTES, MAGIC-UNREAD, SECRET-FALLS-BACK, TRUNC-ONE-SYNC, TRUNC-REST-FIRST, TRUNC-THREE-BYTES, RESUME-CLAIMS-THE-END, STAMP-FAR-IS-ZERO, SYNC-WITNESSES-LATER, SYNC-FAILED-COUNTS, CHECK-OF-ZERO, PAD-BIG-ENDIAN, KEY-HALVES-SWAPPED, ZERO-BECOMES-TWO, SIP-ONE-THREE, META-KEY-UNREAD, PAGE0-KEY-UNREAD, READER-NO-PAD. Survives, in `nucleus-env`'s tests too: STD-ANY-FILE.

## 8. Cost
The author's `measure.rs`, base and tip in turns, medians of five, one committer, `off`, real files: 16 bytes 2,989 to 3,174 ns (+6 %), as the author has it; 100 bytes +4 %. With 1,000 bytes the median is 28 % higher, but the rounds of either side spread over 7.3 to 10.3 us, so that number says nothing; the same in memory is +10 %. A walk of 64 MiB: +2 to +9 %. The load average was 2 to 7.

## 9. What ran
- **vm-gate** on 2b5c6a28 over f23dbafb, one run and the first of the whole crate at this commit: GATE EXIT=0, every STEP EXIT=0, enforcement-tests SKIPPED (no change in scripts/ or tools/), vm-rc=0.
- The scope line gives "only the named files: ok". No `unwrap`, `expect`, `panic!`, `allow` or `unsafe` was added in `src/`; no dependency changed.
- One failure on the way, the gate's own: its key-damage test expected the last commit given, acked or not, and was red in one store of six. With the acked commits as the bound, 600 stores and then the 24 above are 0 wrong.

## Not measured
Commits `on` and several committers' cost; the hash alone; execution on wasm32; Miri and sanitizers; the generator's error arms on a real system.

## Follow-ups
- **A-7d-W1-F1, PRE-RELEASE.** "`StdEnv::secret` refuses a generator that is no character device, and nothing tests it: with that check taken away, every test passes. Give `read_generator` a unit test in `std_env.rs`: a plain file of 16 bytes and a missing path each give `EnvError::Io` with the op `secret`, and the buffer stays as it was."

## For A-7d-W2's author
- Kind 5 is unknown at this tip, so a `Close` is a malformed record and refuses the open; `RecordKind::from_byte`, the walk and the older "kind 5" rows of `wal_codec` change together.
- The walk judges no stamp, and `Chain::stamp` turns a `durable_end` above `lsn` into all-ones, silently. The look has to do its own subtraction, checked, and take all-ones for no claim.
- After an open `durable_end` starts at the opened meta's `wal_start_lsn`, not at the valid end, so the first records of a life claim little until its first sync. That is right (mutant RESUME-CLAIMS-THE-END) and must stay.
- `header_marks` hashes the record's own `lsn` field; at a place the look tries, compare that field with the position first.
- `Whole::stop` is gone and `truncate` zeroes at the valid end whatever stopped the walk, so a `Close` there goes the same way: magic, sync, rest, sync.
