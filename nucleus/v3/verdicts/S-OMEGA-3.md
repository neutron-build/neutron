Card: S-OMEGA-3
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: a9b9e72cdbdc89077da37d4db95465d2d3179dbe
Mutants: n/a (words only; the one new mutant is judged by argument and in the model, not run in code by this gate)
Followups: S-OMEGA-3-F1

## Verdict in brief

S-OMEGA-2-F1 and F2 are closed. The rule as written does what the rule of my model did, and the wider form (any intact copy, misplaced ones included) hides and refuses nothing more. One clause of §19 T4 is missing a case; the words for it are in F1, and they need no card of their own.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit a9b9e72cdbdc89077da37d4db95465d2d3179dbe`, `fresh-gate: base 1693f37f7e04679fccde62648f9690b0ee38f3e1`, `fresh-gate: checks passed (5462 files hashed in 1.62 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 159 of 159 ok in 1159 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## 1. Scope and Acceptance

Only the two docs change: S-STORE.md 21 lines added and 14 removed, C-T0-txn-protocol.md 4 and 3. The card's script (sha256 as the card says) turns the Base into both committed files byte for byte. 6 of the 7 Acceptance lines pass on a clean clone at the commit; the last is the gate above.

## 2. The rule

My model of S-OMEGA-2 compared a `Close` with the newest valid meta. I added the text's form, which compares it with the highest boot id of all intact copies read, and a fault that puts a copy of a meta in a place of the other parity. It has the limits named in verdicts/S-OMEGA-2.md, section 2, but for the misplaced metas.

| Run | Result |
|---|---|
| lost synced writes, bad images, unreadable metas, 6,000 histories: silent losses at an old `Close` while a newer meta was read; no rule / my rule / the text's | 12 / 0 / 0 |
| the same with misplaced copies, 3,000 histories | 1 / 0 / 0 |
| cuts and kills; failed syncs; failed syncs with unreadable metas and bad images; misplaced copies; misplaced copies with failed syncs (2,000 histories each) | no false refusal, no silent loss, in both forms |
| 110 states built as F1's history: plain open refuses by the witness; no rule / the text's | 37 / 67 |

- **Does the wider form hide anything?** No. It can only make fewer `Close`s count, and an open for which a `Close` does not count looks, as every open without a `Close` does.
- **Does it refuse anything?** Only by a witness, which is a witness with or without a `Close`. In a sound store no `Close` lost its count in any run. If a stray copy does take the count away, the cost is the look's time at each open until the copy is written over.
- **The same place.** The walk ends at the `Close`'s start in both cases, as in the model.
- **The other 43 of the 110** lose commits although the open looks: no record there has a stamped end above `E`. That is the general residual of §19 T4, not the `Close`'s.
- 2 false refusals, both of one seed, came in a run of rollbacks with failed syncs and lost synced writes, the same with both forms. It is not a sound store.

## 3. The mutant and the test

CLOSE-OVER-NEWER-META is defined once, stands in the row of I-WAL-CLOSE and is judged by `t_wal_close`. The new form catches it: the later life acks over several syncs, so a record behind `E` has a stamped end above it. My own count: §15 has 55 rows, 479 mutants (478 + 1, none lost), §15.1 has 212 rows.

## 4. S-OMEGA-2-F2

All five points are taken up rightly: (a) C-T0 §2.5, both places, in agreement with §14 step 8; (b) §12.3; (c) `t_wal_malformed`, a stamp and an `n`, and §15.1; (d) §2.2; (e) §14 step 3a, and §12.5 for the walk. I looked at every other place in the two docs that names a `Close`, and found none that contradicts the new rule.

## 5. §19 T4

Exact for an open from the newest meta, a fall-back and an explicit rollback. Not for one that was cut (F1). In the runs with the rule, every silent loss at a `Close` was one of three: the open could not read the newer meta, the device had destroyed all its copies, or a cut fall-back had erased them. The first two are in the text.

## Follow-ups

**S-OMEGA-3-F1** (PRE-RELEASE; words, to go with the next S-STORE card). §19 T4 "What the `Close` can hide" says that the device must lose every copy of every later meta. The store can erase them itself: a fall-back or an explicit rollback past meta `k` retires it (§14 step 4a), and if it is cut before its own boot meta is durable, no copy of `k` is left. An old `Close` that stands at `E` then, or comes back in that window, counts at the next open, which does not look. After a rollback that was cut this gives up only what the rollback was asked by name to give up, after a refusal that named the witness, but the open that completes does not report it. After a proven fall-back that was cut, it takes the loss of the zeros and of the first record as well, as the text says. No rule needs to change. Words: after "(or the open cannot read it, and reports that)" put:

> , unless a fall-back or an explicit rollback past that meta erased them itself (§14 step 4a) and was cut before its own boot meta was durable; an explicit rollback that was cut so may then complete at a plain open, without the report of the witness

## Not run

No store code and no mutant in code beyond the gate's own test run. UNMEASURED: the look's time.
