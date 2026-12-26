Card: S-OMEGA-2
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 5206e51b2b0d3ac973fe13e080db7e04cfcd18a1
Mutants: n/a (words only; the 12 new mutants are judged by argument, four of them also in the model; none was run in code by this gate)
Followups: S-OMEGA-2-F1, S-OMEGA-2-F2

## Verdict in brief

The three additions are right: rollback zeroing in both halves, the fence's sync, and the `Close`. The `Close` refuses no sound store and hides nothing in one. After device losses there is one hole that the text denies: in a fall-back, an old `Close` ends the look although a newer meta is in hand (F1). It needs one more rule or a true sentence, before A-7d-W. The rest is wording (F2).

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit 5206e51b2b0d3ac973fe13e080db7e04cfcd18a1`, `fresh-gate: base 275df38706202d4f2f829e0ee67b4b89516070a1`, `fresh-gate: checks passed (5461 files hashed in 1.55 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 159 of 159 ok in 900 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## 1. Scope and Acceptance

Only docs/S-STORE.md changes, 96 lines added and 60 removed. The card's script (sha256 as the card says) turns the Base into the committed file byte for byte. 10 of the 11 Acceptance lines pass on a clean clone at the commit; the last is the gate above.

## 2. The model

I extended the model of S-OMEGA's gate with the `Close`, the look over two segments, the fence's sync, the zeroing in both halves, read-only opens, page images, and synced writes that the device loses. One record is one slot, four slots a segment. It is a model, not the store: no chunks, hop records, recycling, torn records, threads or misplaced metas.

| Run | Result |
|---|---|
| 4,000 histories a line, about 20,000 kills and 9,678 closes in the plain one: cuts and kills; with failed syncs; with unreadable metas; with damaged images | no false refusal, no silent loss |
| control CLOSE-APPENDED-BEHIND / the right form | 685 / 0 silent losses |
| control CLOSE-AFTER-STOP / the right form | 664 / 0 false refusals |
| boot id counts the `Close` / does not | the same results in every campaign |
| after a cut, a named previous image not whole; fence's sync on / off, no failed syncs | 0 of 59,615 cuts / 31 |
| the same, with failed syncs | 0 of 66,233 cuts / 33 |
| rollback, one failure (16,000 histories): zeroing on / off | 0 / 20 false refusals |
| rollback, two failed syncs in a row and a cut (1,665 rollbacks, 12 continuations each): both halves / the first only / none | 0 / 425 / 102 false refusals |
| lost synced writes and bad images, 18,000 histories: silent losses at an old `Close` in a fall-back; as written / with F1's rule | 23 / 0 |

## 3. The `Close`

- **A sound store** is never refused and loses no acked commit, over closes, failed closes, crashes, rollbacks, fall-backs, failed syncs, restarts without a cut and read-only opens.
- **Step 5's zero at `E` when its own sync fails** is enough. The magic is written and synced anew, whatever was read, before any boot meta or append. A removed segment that comes back holds a `Close` that is still true, and a life that appends makes that segment anew.
- **After a loss** the residual of §19 T4 holds for an open from the newest meta. It does not hold for a fall-back or an explicit rollback (F1).

## 4. The boot id that counts the `Close`

I found no two lives that share an id where it matters, with the count or without it. So the rule does no harm, but the model does not show a need for it. Its reason is by argument: a `Close` stays older than the boot that writes over it.

## 5. The second half of the zeroing

It closes the false refusals and is needed: the first half alone leaves 425 in the forced double failure. It zeroes only segments that step 5 removes in any case, so never a needed one. In one campaign, 2 false refusals of one seed remain; they came from two device faults in a row, not from a sound store.

## 6. The fence's sync

It closes A-7d-E's history: with it, both images named on the device were whole after every cut. The only exceptions, 14, came with unreadable metas, where the open gives up a newest meta it cannot read and the text accepts that. The exception for the WAL span written before the sync is sound: the same bytes over themselves, and nothing is given up by it. I found no other place that trusts what was only read: the retire write goes back to a synced meta, step 5 runs after the fence, step 6 after its own sync.

## 7. The look

Two segments byte by byte, then record by record. What can survive unseen is a witness in a segment further on, behind a stretch where no record is intact at the position expected. The text says exactly that. In the model with lost writes, 1 history of 4,000 had one; with the look over one segment, 48.

## 8. Rows and mutants

My own count: §15 has 55 rows, 478 mutants; §15.1 has 212 rows. The 12 new mutants are each defined once, stand in one invariant's row and are judged for that invariant, and each has a form of its test that can catch it. FENCE-READ-AGAIN is gone. F1 to F7 of S-OMEGA are taken up as asked. W7 (I-SPACE without concurrent deletes) agrees with §10.4 by reading; its proof is for A-5-D's side. Between §2.2, §4.4, §12, §13, §14 and §19 I found no contradiction but F1's sentence.

## Follow-ups

**S-OMEGA-2-F1** (FIX-NOW; words, before A-7d-W and A-7d-F). An old `Close` in a fall-back. §12.2 calls a `Close` too old when its boot is older than the walk's. A fall-back walks from meta `k−1`, so a `Close` of `k−1`'s own life counts, though the open holds the intact meta `k` of a later boot whose image is bad.
- *History:* boot 10 closes at `E`. Boot 11 opens, publishes meta 11 with `wal_ckpt_end` = `E`, and appends acked commits. The device loses step 5's zeros and the first record over the `Close`, and meta 11's image is damaged. The open falls back: the walk ends at the old `Close` at `E`, the proof holds, and there is no look. The acked commits behind it are lost in silence, though stamped records of boot 11 lie there. An explicit rollback in that state does not report them either.
- *What is untrue:* §19 T4 says that this needs both copies of every later meta to be lost or unreadable, and "If one copy of such a meta is left, the `Close` is too old and the open looks".
- *Mend I propose:* a `Close` ends the look only if its boot is not older than that of the newest intact meta the open has read. In the model this took 23 silent losses to 0, and it costs a sound store nothing. Add a form of `t_wal_close` and a mutant. The other way is to state the residual as it is.

**S-OMEGA-2-F2** (PRE-RELEASE; words). The new kind, where kinds are listed.
- (a) C-T0 still gives `n = 0` to `SegmentEnd` alone; a `Close` has it too.
- (b) §12.3's list of kinds names neither `SegmentEnd` nor `Close`, and does not say where they are defined.
- (c) `t_wal_malformed` has no form for a `Close` with a stamp other than 0.
- (d) A reader of draft 7.37 answers XX001 (malformed) to a `Close`. No such reader is released, so nothing breaks now. Say that a new kind after 2.0 needs a new format version.
- (e) The look tries a `len` at every byte. A-7d-W should test `lsn` and the bound `wal_seg_size / 4` first and compute the CRC in pieces, so that no record needs its own buffer beside the 64 KiB (A-7d-C-F4).

## Not run

No store code and no mutant in code beyond the gate's own test run. The author's times for the look (146, 190 and 303 ms for 128 MiB, native and warm) were read, not run again. UNMEASURED: the look's time in a browser, on a phone and with a cold cache; what real devices do when a synced write is lost.
