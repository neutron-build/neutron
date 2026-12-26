Card: S-OMEGA-5
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 24d3e03721f7c2b3a445aaae88199664752a4b75
Mutants: n/a (words only; the mutants of I-WAL-KEY are judged by argument, none was run in code by this gate)
Followups: S-OMEGA-5-F1, S-OMEGA-5-F2, S-OMEGA-5-F3

## Verdict in brief

The construction is sound, and the ruling behind it is right: a keyed hash of the place leaves one secret, the key, where 7.40 needed silence about every value a CRC had touched. S-OMEGA-4-F1, S-OMEGA-4-F2 and S-OMEGA-3-F1 are closed. Three follow-ups, all words. F1 corrects a sentence of a test that asks for more than the open rule gives; A-7d-W1's author needs it before writing that test.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, once, both hashes in full, 07:05 to 07:26. `fresh-gate: commit 24d3e03721f7c2b3a445aaae88199664752a4b75`, `fresh-gate: base f95e4a1c058242acf37294f7aa18915f2c92b246`, `fresh-gate: checks passed (5463 files hashed in 1.40 s)`, `run-tests: 159 of 159 ok in 1115 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`.

## 1. Scope and Acceptance

One commit, one file, docs/S-STORE.md, 40 lines added and 25 removed. The card's sha256 is the one given to me. 5 of the 6 Acceptance lines pass in the card's worktree at the commit; the sixth is the gate above. That the draft was replayed unchanged from 61edd650 is the orchestrator's statement; I did not repeat it.

## 2. The construction

By argument, unless a number says it was run.

- **Two halves of one hash.** SipHash-2-4 under a random key is taken for a pseudo-random function, the usual assumption. Its eight bytes are then independent of each other and of the result for any other place. The `crc` of a record whose content is known gives the pad of that place, and neither its magic nor anything of another place.
- **CRC32C is linear, and that gains nothing here.** Two records at one place share a pad, so the difference of their `crc`s is free of it: it tells what the content already tells. Pads of two places are unrelated.
- **`key_check`** is the hash of 2^64 - 1, which is no record's `lsn`.
- **Chances.** A zero byte becomes 1, so a byte is 1 with 2/256, and the best guess at a magic is 2^-28. Planted every 20 bytes in 128 MiB that is 6.7 million places: 0.025 headers, 5.8 in 10^12 records. A hit gives one place and one bounded CRC, not all places as in 7.40. Repeated crashes add up guesses for one place only.
- **Files copied to someone else.** Whoever holds page 0 or a meta copy has the key, and then nothing here holds. The text says so and names the remedy, a new store. Bytes of the WAL alone give away the places they show.
- **Cost.** One hash of eight bytes for each record sealed or read. I expect it not to matter; UNMEASURED by me.

**Run:** a program of my own (`t.py`, 44 s; outside the repository; a model of the framing, not the crate's code).

| What | Result |
|---|---|
| SipHash-2-4 against published vectors (0, 8 and 15 bytes) | all 3 equal |
| Share of magic bytes that are 1, over 60,000 places | 0.00759 (2/256 = 0.00781); no zero byte |
| 20,000 torn or bit-flipped records, padded `crc` against plain | the same answer each time; none accepted |
| 20,000 whole records at a wrong place; 20,000 under another file's key; 20,000 with part of the magic zeroed | none accepted |
| 3,000 keys with one flipped bit | none passes `key_check` |
| Bits of a pad against bits of the magic, of the next place and of `key_check`, 20,000 keys, pairs of single bits | largest bias 0.0143, noise is about 0.0148 |

The last row is a check for blunders and no proof of the hash.

## 3. Corruption and tears

The same number is xored in on both sides, so the padded `crc` finds what the plain one found. A recycled segment's old records keep a right magic and `crc` for their own `lsn` and fail at the test of `lsn` against position, as before; LSN-CHECK-SKIP keeps its meaning because the hash takes the field. Another file's record fails at the magic but for about 2^-32. A copy of the same store has the same key: the directory of its own separates the two, as §2 says.

## 4. The key's life

No fallback; a generator that fails or gives zeros fails the creation with 58030 before a file is made. A damaged key makes its copy not intact, the verdict of a bad CRC, and a wrong key passes with 2^-64. A later `format_version` still gives 55000. Copies that disagree are refused by `key_check`, naming the place. I found no store that opened before and is refused now, except by damage that was refused before under the CRC.

**Is telling `key_check` harmful? No.** It is one result of the hash. To use it one must try 2^128 keys. It would confirm a guess only where the generator is weak, and it lets someone see that two texts come from one store. The stricter form costs nothing, so its words are F2.

## 5. "Only the key may never be told"

Enough. §2.1 names error texts, reports, log lines, debug forms, functions and the raw bytes of a header record; `t_wal_key` *Told* tests texts and debug forms.

## 6. Closures and what §15 catches

F1 is closed by the construction, F2 (a) to (e) are placed, and §19 T4 has S-OMEGA-3-F1's words. A search for the old magic, the CRC's old start and KEY-ZERO-BYTE found them only as history. Leaving out the magic's key is MAGIC-CONSTANT, the pad STAMP-UNSEEDED, the place MAGIC-ONE-PLACE. A pad made of the magic's own bytes would tell the magic with the `crc`. The exact-bytes check of *Used* fails such a build, but no mutant is named for it (F3).

## 7. Follow-ups

**S-OMEGA-5-F1 (FIX-NOW, words, in A-7d-W1's card or before its test is written).** §15 I-WAL-KEY *Damaged* says of a key damaged in "every copy but one": "so it selects the same meta and recovers every acked commit". That is false for some choices of the one. If it is page 0, no meta is left, and the open fails with XX001. If it is a copy of the older checkpoint, the older meta is selected. If it is a slot copy, page 0 and both replica blocks are damaged, and there is no identity. The comparison with a damaged `crc` is right. Replace "so it selects the same meta and recovers every acked commit, and with the key damaged in all five" by: "the same meta selected, the same commits recovered or the same refusal; with one copy damaged, whichever it is, it recovers every acked commit; and with the key damaged in all five".

**S-OMEGA-5-F2 (PRE-RELEASE, words).** §2.2, in both places, "detail: page 0, the field and its value" and "detail: the place, the field and its value": put "(for `key_check`, the field alone)" behind "its value". In §2.1, behind "Everything else may be told, `key_check` and every `crc` too.", add: "A refusal names `key_check` without its value all the same (§2.2): the value helps nobody, and it would mark the store."

**S-OMEGA-5-F3 (PRE-RELEASE, words).** §2.1 and I-WAL-KEY, one mutant more: "**PAD-FROM-MAGIC**: the pad is made of the same four bytes of the hash as the magic, so a told `crc` gives the magic of its place." Caught by `t_wal_key` *Used*.

## 8. What A-7d-W1's author must know

- F1 above: the expected outcome is that of the same copies with a damaged `crc`, computed by the test, not "recovers".
- **`recover/truncate.rs` line 80 must change, not only its numbers.** It leaves out the separate sync of the zeroed magic where the walk stopped with `StopReason::Magic`. That was argued from one constant magic: no mix of zeros and a wrong magic is a right one. With a magic that depends on the `lsn` field, a torn `lsn` stops the walk with `Magic` too, over a magic that is right for the place, and zeroing can then mend the `lsn`. §14 step 5 already says the magic goes first whatever the walk stopped at. The draft card allows this file "numbers and their words only": either widen that, or name the card that removes the exception and order it before a release. By reading; I did not build the schedule.
- The draft's `BadField` rule, `key_check` without a value, is the stricter form and agrees with F2.
- The draft's list of types that hold the key or a header's bytes is the right guard. An assert or panic that prints an `Identity` is safe only through `WalKey`'s own `Debug`.
