Card: S-OMEGA
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 0fc68978ee5152ba3df413aaf321a3ec30e7a9fa
Mutants: n/a (words only; the 36 new mutants are judged by argument in section 7, none was run in code by this gate)
Followups: S-OMEGA-F1, S-OMEGA-F2, S-OMEGA-F3, S-OMEGA-F4, S-OMEGA-F5, S-OMEGA-F6, S-OMEGA-F7

## Verdict in brief

The five changes of behaviour are right, and I object to none of the orchestrator's rulings on them. The stamp refuses no store that kept what it synced, but for the one case the text names, and that case can be closed cheaply (F3). Writing the span again closes the loss and makes no new silent one. What is left is words: a test that the stamp has made blind for one older mutant (F1), two gaps in how the open looks for a stamp (F2), a sentence on the replay that is untrue (F4), and smaller places (F5, F6).

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit 0fc68978ee5152ba3df413aaf321a3ec30e7a9fa`, `fresh-gate: base e79342f2887fc477a414864e352b0a9e463b2082`, `fresh-gate: checks passed (5460 files hashed in 1.80 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 159 of 159 ok in 1448 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## 1. Scope and Acceptance

Only the three docs change. The card's script turns the Base (its three sha256 are right) into the committed files byte for byte. 17 of the 18 Acceptance lines pass on a clean clone at the commit; the last is the gate above.

## 2. The model

To attack changes 1 and 3 I wrote a small model of §12.4 and §14 steps 1, 3, 3a, 4a, 5 and 8: a cache and a device, syncs that fail and lose part of what they covered, restarts with and without a power cut, recovery cut at any write or sync, segments removed and returning, unreadable metas, damaged images, the explicit rollback asked again. One record is one slot, four slots a segment. It is a model, not the store: no hop records, chunks, recycling, torn records, threads or misplaced metas. 20,000 histories a line, 8 lives each (14 and 30 for rollbacks).

| Run | Result |
|---|---|
| cuts and kills only | no witness |
| the same with failed syncs | no witness |
| control: stamped with the append position | 4,098 refused |
| failed syncs, newest meta unreadable at times; look on | 36 refused, 0 acked commits lost in silence |
| the same, look off: span written again / not | 22 / 30 silent losses |
| failed syncs, newest image damaged at times; look on: span written again / not | 51 / 74 refused, 0 silent |
| the same, look off: span written again / not | 0 / 4 silent losses |
| many rollbacks and failed syncs, 32,000 histories | 10 refusals by a record that a rollback had given up |
| the same, the rollback zeroing segments before it removes them | 0 |

The 22 fit the residual the text states: the bytes went before any open went back.

## 3. The stamp (B1)

**Can it refuse a store that no device damaged?** I tried these orders:
- **Batches.** `durable_end` never passes a record that is not yet written, so the distance is never negative. A value read before the seal, or while a batch is built, is a smaller claim and still true.
- **Failed syncs, makings and renames.** They raise nothing (§12.4), so nothing is claimed from them.
- **A restart without a cut.** The next boot starts at the walk's start, not at the valid end, and claims the older bytes only after its own sync. If that sync succeeded over an earlier failure, the bytes really are lost after a cut, and the refusal is right.
- **A walk from an older meta.** Bytes below a boot's own start were synced by step 1 of the meta it opened.
- **A former life.** Its records are of an older boot. If its boot meta never became durable, it appended nothing.
- **Recycled segments.** The `lsn` fails.
- **More than 4 GiB unsynced.** No claim.
- **A repeated boot id.** The author's bound is right: an explicit rollback with an equal id, a failed sync of `wal/`, then a cut. All 10 cases in the model had exactly these.

**What an intact later record proves.** That its writer had counted every byte below its stamped end as synced, so at least one such byte at or past `E` no longer reads back. It does not prove that an acked commit is gone: the bytes may be a `SegmentEnd`, an `off` commit or chunks of an aborted transaction. The text claims no more.

**The cheap closing.** The rollback itself can do it (F3), with no change to C-T0 §2.5 and no id to keep over a cut.

## 4. A read error in the look (B1)

I agree with the author. The bytes behind `E` would not be replayed in any case, a power cut itself can leave an unreadable sector there, and a refusal would shut a sound store for good. A loss can hide there, but not in silence, on two conditions. The look must go on past the bytes it could not read, which the text does not say (F2). And the report must reach the caller, since step 5 then zeroes the evidence and no later open can tell.

## 5. 58030 for what a failed read may hide (B2)

The old reason was that a torn page 0 is damage already seen (draft 7.18: 58030 where "the open has seen no damage"). It is no longer good. The damaged page is not why the open refuses: it refuses for want of a replica, which a later open may read. §14 step 4a item 1 has held the same principle since S-LAMBDA. I found no refusal of the open rule that a failed read can cause and that is still XX001. The one left, after the fence has zeroed the place itself, is stated and right.

## 6. The span, written again (B3), and the replay (B5)

- **It closes the loss.** Every way to give up a meta passes it: proven fall-back, explicit rollback, and the fence over a failed read. A fence that zeroes only places that read as zeros needs none: whoever wrote those zeros had made the span durable first.
- **A cut in the middle.** The bytes written are those just read and checked, over themselves. Whatever part arrives, the device holds the old bytes or the same ones, and meta `k` still stands.
- **A sector spoiled by the write itself.** The file's model excludes this, as it does for the fence's own copies. If it happens in a fall-back, the proof fails and the open refuses. If it happens before a fence, later records are witnesses. Only the last sync's records could go unseen, and that needs an unreadable meta, a cut and a spoiled sector together.
- **A failed sync there** ends the open before the retire write, and the next open writes the bytes anew.
- **The magic first (B4)** is right: the second run of `t_wal_trunc_magic` is A-7d-C-F2's case.
- **The identical op (B5)** is right as a rule. Its consequence is overstated (F4).

## 7. Rows, *Needs*, mutants

My own count: §15 has 54 rows, 467 mutants (431 + 36, none lost), §15.1 has 211 rows. Each new mutant is defined once, stands in one invariant's row and is judged for that invariant.

**The rows the card closes** hold against their verdicts: A-4b-SWEEP-MISS (the text keeps the first fence, the mend that my probe at A-7b-N's gate showed to work), A-7b-COLD-WORDS, S-PSI-F1, F2 and F4, A-7d-B-F2, A-7d-C-WORDS, A-7d-SPEC-F10. S-IOTA-F1 was closed by A-7d-SPEC, as the card says. R-1-memory's numbers, worked again: `F` 5,859 and 915,602, pool 48,750,664 and 7,617,813,448, `B_min` 3.01, 8.44 and 40.88 MiB.

***Needs*.** S-PSI-F2's cells are all there. One new cell lacks a card (F5).

**The sweep, against its code.** I compared §10.4 with A-4b-SWEEP at 1d4c6221 and its author's words W1 to W6, by reading only. They say the same: the token holds the leaf step's fence only while a cascade is under way, the cascade ends at that one, and no later descent reads it again. `x` is the resume position itself, so the token has the three keys R-1-memory §5.1 allows, not four. S-OMEGA says nothing that the code does not do. Names and cells differ (F7).

**The new mutants.** Each row names a test that could catch it, with one condition for STAMP-NO-CLAIM-COUNTS (F5). The 14 of A-7b-N and COLD were caught in code at their own gates.

**Older points left alone.** None blocks a card. A pass 2 that fails after its fence has zeroed unreadable copies of meta `k−1` needs three faults, and the zeros cannot be put off, because the place may hold meta `k+1`. A-7d-C-F1 and F5 need a faulty writer. A-7d-C-F4, the buffer for a long `len`, matters more now: the look can try a `len` at every byte, so A-7d-W should bound it by `wal_seg_size / 4` and test `lsn` before the CRC.

## Follow-ups

**S-OMEGA-F1** (FIX-NOW; words, before A-7d-W and A-7d-F). `t_fallback` can no longer catch FALLBACK-NO-PROOF. The *Unproven* form still says that under it "the plain read-write open succeeds without the lost commit". But the same paragraph says that the records behind the lost one are a witness, and item 2 runs step 3a, with the look, before the proof. So the mutant's open fails with XX001 as the right one does. I-WAL-WITNESS's list of tests that must assert their detail leaves out the unproven fall-back. Add a run with no witness: the lost record in the last sync before meta `k`, and nothing appended after it. Also say which detail a fall-back gives when both reasons hold, and that it names the explicit rollback.

**S-OMEGA-F2** (FIX-NOW; words, before A-7d-W). Where the look stops. (a) Say that a read error does not end it: it goes on behind the unreadable bytes and in the later segments. Test: an unreadable stretch before a witness. (b) In a later segment the look ends at the first position with no intact record. So if one lost stretch runs over a segment's end, a surviving witness behind it in the next segment is missed. "What it does not prove" speaks only of losses "that no surviving record names". State this limit, or search the first later segment at every byte too.

**S-OMEGA-F3** (PRE-RELEASE; words, then A-7d-F). Close the false refusal: an explicit rollback zeroes each segment it will remove, whole and in place, and syncs it, before the removal. If the removal is then lost, zeros come back. Cost: only at a rollback. The model went from 10 cases to none.

**S-OMEGA-F4** (FIX-NOW; words, before A-7d-G). §14 step 4: "a pass 2 over an image that already holds the transaction writes nothing for it" is untrue when the transaction wrote a key twice with different values, or reverted it. The first op differs from the entry that is there, so it replaces it, and the last one puts it back. A read-only open still needs pool for those. Limit the sentence, and I-CHUNK-SUPERSEDE's "finds no page dirtied", to keys with one op.

**S-OMEGA-F5** (FIX-NOW; words, before A-7d-W). `t_wal_witness`: *Needs* lacks A-4c0, whose harness its first form uses. The record with a stamp of all-ones must lie more than 2^32 − 1 bytes past `E`: nearer, its distance ends below `E`, and STAMP-NO-CLAIM-COUNTS changes nothing.

**S-OMEGA-F6** (PRE-RELEASE; words). Places that still speak as draft 7.36 did, or too widely:
- (a) §19 T4 lists "per-batch `durable_end` witnesses with a forward scan past the stop" under "not in 2.0".
- (b) §12.4 "Why" still has every commit lost "without detection", where §15's row now says XX001; §12.5's BOOT-ID-EQ-STOP and other mutants still "return `Ok`" where a witness may refuse.
- (c) `t_sync_fail_restart` says of all its forms that every open succeeds, and (g) allows XX001.
- (d) "A rollback that was cut" names one state it does not cover, a meta whose writes were lost. Both copies torn by the device do pass its test. That is an explicit and reported choice, but the text should say so.
- (e) `t_fallback`'s cut "between that rollback's retire write and its boot meta" must come before step 5 has erased the witness, or the plain open succeeds.
- (f) E4's oracle (A-8a, A-7f) must accept a refusal by a witness as explained by its fault, as §12.5 "Status" says for a splice.

**S-OMEGA-F7** (PRE-RELEASE; words). §10.4 and the sweep's code. The mutant is FENCE-READ-AGAIN in the text and FENCE-REREAD in the code, which has two more forms: FENCE-REREAD-JUNCTION and FENCE-DONE-BY-PATH. Take one name and define the two. Row I-GC-COMPLETE at A-4b-SWEEP: *Needs* lacks A-4b-B, A-7b-N-COLD, A-4c0 and A-4c-B, which that card depends on, and the row could name `sweep_beside` and `sweep_race`. W4, why a pass misses no entry, is worth taking: §10.4 now gives the rule, but not the whole reason.

## Not run

No store code and no mutant in code beyond the gate's own test run. The author's prototype numbers (55,822 opens, 75%) were read, not run again. UNMEASURED: the look's time at an open, natively and in a browser; the CRC's seed; what real devices do to a sector rewritten with the same bytes during a cut.
