Card: A-7d-C
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session abb07f09-5b64-40d4-b465-93a7d25f0503 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: bc59459d9198f88baeaf0c18ac82437747268215
Mutants: on a test machine at opt-level 1, against `recover_scan` and `recover_crash` (WORLDS 400); the unmutated controls pass both. The card's 56: all caught by the card's tests on this tip. The gate's own 23: G-REACHES-GT, G-REACHES-TS-GT, G-FAILING-LAST, G-LONGEST-UNCHARGED, G-CREATES-STAY-CHARGED, G-DROP-LOWEST-W, G-SECOND-MARKER-ONLY-CHUNK, G-SECOND-MARKER-ONLY-MARKER, G-PENDING-LOST, G-CREATES-OF-UNMARKED, G-FRONTIER-OF-SECOND-WALK, G-BOOT-OF-META, G-MAGIC-HALF, G-REMOVE-FIRST, G-ZERO-SHORT-BY-ONE, G-FRONTIER-T, G-HEAD-FROM-META, G-BOOT-EQ-RECORD, G-START-SEG-ZERO-SKIPPED caught | G-ZERO-ONE-PIECE UNCAUGHT (A-7d-C-F3; the gate's own test catches it) | G-SPLICE-FIRST-RECORD-OK UNCAUGHT, equivalent (a cause already refuses) | G-MAGIC-ONLY-AFTER-CRC UNCAUGHT (NIT) | G-WHOLE-ANY-READ-ERROR UNCAUGHT (NIT, ruling 7)
Followups: A-7d-C-F1, A-7d-C-F2, A-7d-C-F3, A-7d-C-F4, A-7d-C-F5

## Verdict in brief
I found no way for pass 1 or the truncation to lose an acknowledged commit without a media fault, and no accepted record behind a hole. The silent losses after damage are S-STORE's stated limit and no more. Five follow-ups: one gap needs a faulty writer, one a failed sync and then a power cut, one is memory, two are a test and the place of a check. The tests ran on test machines, each run with vm-rc=0; the official check is vm-gate, base 7d7f3acd.

## 1. Acknowledged commits
The judge is the gate's own. Its oracle reads the bytes again from §12.5 and §14 steps 3 to 3b; it shares only the record decoder and the CRC with the code. Each open compares end, causes and their order, class, last record, markers, `largest_ts`, creates and charge.
- **Lives over the real `Writer`**, two threads committing, chunks and markers, flips and recycling; cuts keep any 16-byte pieces; opens are cut again and again. 20,000 stores, 160,000 lives, 179,092 opens, 19,092 of them cut, 27,857 proven fall-backs, 1,016,905 `on` acks, 5,430 records that end a segment exactly: 0 wrong.
- **The same with failing calls**, where a failed write or sync may have done part of its work: 160,000 lives, 73,666 of them with a failure in the session, 714,595 `on` acks: 0 client acks lost. In 29 opens a frontier lay below what a checkpoint's sync had covered, after an earlier failed sync and before that checkpoint's meta was written; nobody had been told of them (I-OPEN-TRUST, "Residual"). An older meta opened after a failed sync lost an ack in 111 of 23,824 tries: the same residual.
- **The store's own `Checkpointer` and `StoreWal`**, 7 checkpoints, one thread: 19,724 power cuts, each opened and truncated up to three times with cuts inside, 0 wrong; the pass from the meta before proved the newest one in all 19,564 tries.
The first full run showed 19 wrong lives. That was my judge: it took a checkpoint's sync for an ack also after an earlier failed sync. The numbers above are from the run that keeps client acks apart.

## 2. Verdicts and cuts
240,000 cases on crafted WALs with up to three damages: flipped bits, zeros, moved bytes, exchanged, lost and shortened segments, failing reads and opens, and fields changed under a right CRC. All eight causes came up, alone and together, in 38 outcomes. Outside the gap of F1, 0 differ from the oracle: the lowest cut wins, a read error is 58030 when it is the first cause, and no refusal made a writing call. Each whole one was truncated and compared byte by byte, and the next pass gave the same.
A dependency or drop cut below `wal_ckpt_end` also lists `WalLoss`, though no bytes are lost. NIT: the detail can mislead; the refusal is right.

## 3. Damage without a verdict
**It is exactly the accepted limit.** §14 "Post-sync damage" says for bytes at or above `wal_ckpt_end`: the valid end stops at the damage, and synced, possibly acked, commits past it are lost "**without detection**"; §19 T4 names it as the cost. The exceptions it lists are a splice, a segment file cut short anywhere but in the header at a hop, and a record that does not decode. Of 76,668 damages there, 21,854 lost an ack in silence. Every one ended in a stop that §12.5 calls clean: magic, length, CRC, or a hop to a segment that is missing or shorter than a header. No exception was silent.
**An idea, not a fault.** An intact record in a later segment does not prove a loss: healthy stores after a power cut show it too (2,288 opens in section 1). A record could carry the writer's `durable_end` from when it was sealed: an intact record behind the stop that names a higher one proves the loss. It costs 8 bytes a record and a look behind the end at open, no extra write or sync; a lost tail stays unseen. It changes the format, so it is for the owner before 2.0.

## 4. The two rulings beyond S-STORE
**The magic first** is enough within one life of the device. All 92,736 subsets of the pieces, over 16 alignments, two lengths and nine cuts, left the end where it was. No subset crosses a segment's border: a stop there has 53 bytes of room. It is not enough after its own sync fails (F2).
**A second marker, or a `Chunk` behind it**, cannot come from a correct writer: `Writer` refuses both under the lock that reserves. After a restart the boot id is above that of every accepted record, so a number used again is another transaction. Where an id repeats after a meta rollback (§12.5 "Residual"), old records are only met after more damage, and a refusal is then right. The check has a gap at `T` (F1).

## 5. Where the writer starts
The boot id was above the meta's and every accepted record's at each open. The start segment stays even when the valid end is its first LSN, and every other segment at or above the end goes. Recycled segments, old boots' records and exact ends came up in the runs above.

## 6. Memory
What pass 1 collects is charged first, and a limit one byte below the charge gave 53200 each time. The buffer is not: with a damaged length and a limit of 1,000 bytes, the walk read 67,108,857 bytes at once in a 64 MiB segment and `charged` stayed 0. It is bounded by one segment and held once, so no loss and no endless growth, but it breaks R-1-memory §5.3 (F4).

## 7. Time
On a real file of a test machine, with a 64 MiB tail: pass 1 took under 0.1 ms, the truncation 73 to 105 ms, the same for zeros and for old bytes. **The zeros are needed even when the tail reads as zeros**: after a failed sync the device may hold something else (§14 step 5, TRUNC-SKIPS-ZEROS). The price is up to 64 MiB written at each open. An idea for a spec card: a mark of a clean close that lets an open skip it.

## 8. Notes
- NIT: `tests/recover_scan.rs`: the doc line "Any act fails: ..." stands above `zeros_complete_no_torn_record`, not above its own test.
- NIT: no test makes a second walk meet a read error (ruling 7), and none shows that the magic goes first at a stop other than `Crc`.
- Ruling 5 is right in itself; its place is F5.

## Not measured
A whole open (A-7d-E): the fence, pass 2, the retire write and the boot checkpoint around these calls. A real disk's power cut. A slow disk or a phone. More than two committing threads. A run on wasm32. Miri and sanitizers. The gate's own tests as judges of the other mutants: their column of that run is void, since its control was red; only the four survivors were judged again under a green control.

## Follow-ups
**A-7d-C-F1** PRE-RELEASE (other; needs a faulty writer). `Facts::see` knows only markers above `T`. If a transaction's first marker is at or below `T`, a second marker or a `Chunk` behind it is taken. Its earlier chunks then count as applied at the second ts, but their `RequireCkpt` and `DropTree` were forgotten at the first marker, so step 3b does not judge them: in 7 of the 577 cases that differ from the oracle, the store opens where it must refuse. Change: judge them, or refuse a marker whose `nchunks` is not the number of chunks since the last marker. Test: chunk with an unmet `RequireCkpt`, marker at `T`, marker above `T`.

**A-7d-C-F2** PRE-RELEASE (other). `truncate.rs` promises: cut anywhere, the next walk ends at the same place. If the sync of the magic fails and the process starts again, the next pass reads a zero magic, stops with `Magic` and skips the magic's own sync, while the device still holds the old one. A power cut then can complete the torn record: the end moved from 258 to 488 and the frontier from 2 to 4 (2 of 4,096 states). What comes back is the writer's own unacked commits, before any open has finished, so nothing acked is lost and nothing given up returns. Change: write and sync the magic first whatever the stop was; one more sync at each open. Or limit the promise.

**A-7d-C-F3** PRE-RELEASE (tests). Every tail in the tests is shorter than the 64 KiB piece, so a `zero` that stops after its first piece passes them all, and would leave old records in a real segment. The code is right: with a 1 MiB segment and five ends, every byte was zero on the device. Test: that one.

**A-7d-C-F4** PRE-RELEASE (other; with the card that brings the ledger). The buffer of section 6. A record is at most `wal_seg_size / 4`, so the walk can stop at a longer `len` before it allocates; what is left must be charged before it grows, or read in pieces.

**A-7d-C-F5** PRE-RELEASE (other; best settled in A-7d-E). A tail under 53 bytes is refused in `truncate`, but `whole` has passed by then: the fence, pass 2's evictions and a retire write may already stand, and a read-only open reports a complete store. Only a faulty writer leaves such a tail. Change: let `whole` refuse it, and keep the check in `truncate`.
