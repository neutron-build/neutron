Card: S-OMEGA-4
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: eea590e9c841e238c9137b34adbeb98b8a265ee5
Mutants: n/a (words only; the 4 new mutants are judged by argument, none was run in code by this gate)
Followups: S-OMEGA-4-F1, S-OMEGA-4-F2

## Verdict in brief

The key is the right mend, and a secret of its own is better than the `creation_uuid`. The format can stay as written. But the list of what is never told has a hole and one contradiction. The `crc` of page 0 or of a meta gives away the half of the secret that guards the record's CRC, and §14.1 still tells two record `crc`s (F1). Both are words, and A-7d-W1 must have them. The rest is in F2.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit eea590e9c841e238c9137b34adbeb98b8a265ee5`, `fresh-gate: base a9b9e72cdbdc89077da37d4db95465d2d3179dbe`, `fresh-gate: checks passed (5462 files hashed in 1.79 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 159 of 159 ok in 1083 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. Two runs: the first machine was lost at test 3 of 159 (exit 97, `rc=lost`), which is no result.

## 1. Scope and Acceptance

Only docs/S-STORE.md changes, 33 lines added and 14 removed. The card's script (sha256 as the card says) turns the Base into the committed file byte for byte. 5 of the 6 Acceptance lines pass on a clean clone at the commit; the last is the gate above. This card stands whatever becomes of S-OMEGA-3-F1, whose words are in §19 T4, which this card does not touch.

## 2. Does it hold?

**The secret has two halves.** The magic, about 32 bits, and the CRC state after the eight key bytes, 32 bits. A client needs the first to make the look work, and both to make a record.

**The CRC half can be computed from a header's `crc`.** CRC32C is affine, and page 0's `crc` ends directly behind the key. Its other fields are the format, the settings and the `creation_uuid`, which are no secrets. I computed the state every WAL record starts from out of page 0's `crc` alone: right in 20,000 of 20,000 trials with random keys. From a meta copy's `crc`, with its other fields known: 2,000 of 2,000. §2.1 forbids telling the `crc` of a WAL record only. With that half known, a full 128 MiB of guessed magics holds a valid record with a chance of 0.16% again, the number the card sets out to remove (F1).

**Where the text or the code tells such a value now:**
- §14.1, "Splice: salvage": the open "reports the splice (the record's LSN, its `prev_lsn` and `prev_crc`, the walk's predecessor's start and `crc`, and the cut)". §14 step 3a was changed, this was not.
- The merged `meta.rs` `check_crc` writes both `crc`s of page 0 or a meta into its error. By reading, the writer's own checks in `ckpt.rs` pass it on; the open rule does not.

**Other ways I tried,** by reasoning only:
- *Names and environment errors* give the `creation_uuid`, which no longer matters.
- *A value read back, amcheck, salvage output:* none hands out WAL or header bytes.
- *Differences of two `crc`s* are free of the key and tell nothing.
- *Timing:* a guess at the magic is tested by a crash and a timed open, 6.7 million guesses at a time out of 2^32. That is the 0.16% a crash for a hit on the magic alone, and a hit brings only the bounded work of §14 step 3a.
- *Witness reports* give LSNs, boot id and stamped end, no secret.

**The numbers** are right: 6,710,886 places, 0.0016 headers and 3.7 in 10^13 records in 128 MiB.

**The splice's diagnosis** stays useful. The LSNs say where, and "the `crc`s differ" says which of the two cases it is. Whoever needs the values has the file.

## 3. What knew a record by its magic

I found no reader that has no identity. Salvage, the explicit rollback and the look all come after §2.2's rule, and without an identity there was no open or salvage before either. A recycled segment's old records keep the magic, and fail by `lsn` as before.

**Zeroing.** A cut leaves each of the four bytes old or zero, wherever a sector border lies. With no zero in the key, every partly zeroed magic differs from it: 0 matches over 20,000 keys and all 15 partial patterns each. A record written over zeros and cut in its magic is none either.

## 4. Losing the key

Nothing that opened before is refused, and no wrong key is used. `wal_key` stands in the same five records as the `creation_uuid`, under the same CRC, and is written with it. So an open has the one exactly when it has the other. A copy with the file's `creation_uuid` and another key can come from no fault within the file, and is refused as one with another `page_size` is. Creation may draw a second `creation_uuid` for a taken name; the key does not suffer.

## 5. Copies, the source, the close

- **Copies.** A copy shares key and identity. §2 already keeps the two apart by directory. One sentence of §12.2 promises too much, and the text does not say that a leaked key stays leaked (F2).
- **The source.** "Whose failure fails the creation before it has made a file" is right, and the order in §2.3 step 0 agrees. An open needs no secret. In wasm32 `StdEnv` is not built today, so a browser backend must bring its own; the text allows no fallback but does not say so of the backend itself (F2).
- **The close of a store that was only read** is right. The two syncs come before the `Close`, so it never stands in a file whose length or name may be lost, and it claims no byte of theirs. On a full or read-only file system the write fails, the close returns that error, and the next open looks. What a failure of the two syncs before it does is not said (F2).

## 6. Rows and mutants

My own count: §15 has 56 rows, 483 mutants (479 + 4, none lost), §15.1 has 213 rows. Each new mutant is defined once, stands in one row, and is judged by `t_wal_key`, whose text can catch it. KEY-TOLD needs F1's addition.

## 7. What A-7d-W1's draft names

Read against A-7d-E's tree (d4c48b9a). It names all ten implementations of `Env`. Missing or not said:
- `tests/ckpt_support/mod.rs` builds an `Identity` and is not in *Touch only*; the tests will not compile without it.
- `meta.rs` `check_crc` must not print a `crc` (F1).
- `BadField` carries a `value`, and `open.rs` prints it ("its {} is {}"). For `wal_key` that would be the key itself.

## Follow-ups

**S-OMEGA-4-F1** (FIX-NOW; security; words, before A-7d-W1's code is gated). What is never told.
- (a) §2.1 "Never told": for "or the `crc` of a WAL record, from which a client that knows the record's content could work out half of it" put:

> or the `crc` of a WAL record, of page 0 or of a meta copy, a stored or a computed one: from each of them a client that knows the record's other fields can work out the state in which the CRC of every WAL record begins

- (b) §14.1 "Splice: salvage": for "its `prev_lsn` and `prev_crc`, the walk's predecessor's start and `crc`, and the cut" put:

> its `prev_lsn`, the walk's predecessor's start and, where these two are equal, that the `crc`s differ, without a `crc`'s value (§2.1, I-WAL-KEY), and the cut

- (c) §15 I-WAL-KEY, *Told*: for "nor a WAL record's `crc`" put "nor the `crc` of a WAL record, of page 0 or of a meta copy", and add to the texts it reads those of creation's and the checkpoint's own check of a header (§9.2). KEY-TOLD's definition: "shows the key, or one of those `crc`s".

**S-OMEGA-4-F2** (PRE-RELEASE; words).
- (a) §12.2, "the key makes another file's records fail at the magic already": not those of a copy of the store, which has the same key. Say so, and add to §2.1 that the key is never changed: once a copy has leaked, the remedy is an export into a new store, which draws its own.
- (b) §2.1 "Where it comes from": an `Env` that has no such generator returns an error and never a weaker value, and creation then fails with 58030. An open asks for no secret. Creation gives up with 58030 after a stated number of draws with a zero byte (about 1.6% of draws have one), so that a generator that is stuck at zeros cannot hold it for ever.
- (c) §2.2, details "the field and its value": but for `wal_key` (§2.1).
- (d) §12.4: if one of the two syncs before a `Close` fails, the close writes no `Close` and returns the error.
- (e) §2.2 says that any change to a pinned layout is a later format version. This one changes two layouts and keeps version 1. Say that it needs none because 2.0 is not released.

## Not run

No store code and no mutant in code beyond the gate's own test run. The author's `predict.py` and the times of the bounded look were read, not run again. UNMEASURED: the timing channel; a secret generator in a browser.
