Card: A-7d-SPEC
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent, third gate and its limited re-gate (Opus 5.6, claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text, but the replacement words of the third verdict's R1, R2 and F7, which the author took, are this gate's
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 3beb02cb338310a41318512a54388d56c6bf1b25
Mutants: n/a (words only; seven of I-CREATE-WHOLE's eleven failed in this gate's model at the third verdict, the rest are judged by reading; none was run in code)
Followups: A-7d-SPEC-F10

## Verdict in brief

The third verdict (`e8dbc41f`, REWORK on `79a38223`) is answered. This re-gate judged `git diff e8dbc41f..3beb02cb`, eight changed lines of docs/S-STORE.md, and what they touch in the rest of the text. The full review of the design, the model `m3.py` and its results are in that verdict and in `~/.cache/nv3-review/gate-A-7d-SPEC-3/`. With the new words the model finds no path that loses or hides an acked commit, and no interrupted creation that blocks the next.

## The rework

- **R1 is closed.** The creation lock is `creation.lock`, one for the directory. §2 also says that a directory holds one store, under the constant name `pages`, as `ckpt.rs` has it.
- **R2 is closed.** A leftover may go only while no creation and no open runs in the directory, and the same holds for the lock file. Both rules were run in the model at the third gate (flag `quiet`): no fault.
- **CREATE-LOCK-BY-NAME left out: agreed.** With one constant page file name, a lock file named after it is one file for everybody, so the mutant behaves as the text does and no test can catch it. If a later card allows a second name in a directory, it must bring the mutant with it.
- **F7's words are in**, in §2.3 and as the one exception in §14.1. The model ran that form at the third gate: no fault.
- **§2.2's new sentence is right:** meta 0's boot id is 0, and the creating session goes on with boot id 1. It agrees with §2.3 step 6, with the `boot_id` field's row and with §14 step 8's rule, which gives 1 after meta 0. No later boot has id 0, as before.
- **The look at segment 0** ends at the first byte that is not zero. That was a NIT; it is right.
- **The NITs left alone** would not make a later card build the wrong thing.

## F1 to F9

All closed. F1, F2 and F6 by their words; F3, F4 and F5 because no creation takes anything over; F7 by its words. F8: its first half by the rule of one store per directory, since an open takes the page file named `pages`, so a copy beside the original under another name is opened by nobody; its second half by the sentence on syncing a copied or moved store. F9: no two stores share a directory, so an open's removal of temp files meets only its own store's.

## Checks run

- fresh-gate.sh run on a test machine by vm-gate, on `3beb02cb` with base `2606877c`: `GATE EXIT=0`, every STEP line EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), `vm-rc=0`.
- blocks.py (`a180f435…`) on the Base's two files: 67 + 4 edits, and the committed files byte for byte (S-STORE `d683b29f…`, R-1-memory `e3b2483d…`).
- The 10 Acceptance lines other than gate.sh: rc=0 each, on a fresh `--no-local` clone of the tip.
- §15 against §15.1: 206 rows, 431 mutants, 24 judged only on Phase B cards, 53 invariants, 69 named tests, no mutant without a judge; unchanged since the third verdict.

## Not run

No mutant and no test of this card was run in code, since it has none yet: UNMEASURED until A-7d's cards. The model was not run again; the words it tested are the ones now in the text. What a browser does with a rename of an open file was not measured.

## Follow-ups

**A-7d-SPEC-F10** (PRE-RELEASE). PRE-RELEASE: C-T0 §2.5 says "The creating session's id is 0 (S-STORE §2.2)", and its changelog says the same. S-STORE §2.2 now says that only meta 0's boot id is 0 and that the creating session goes on with 1. C-T0's next draft follows it. Nothing found rests on the old value: boot ids are compared for equality and order only.

NIT: §2's list of what the store's directory holds leaves out C-T0 §2.1's temp files.
NIT: §15's I-ONE-OWNER row, "hold it until the last use of the file", does not name §2.3's exception; §14.1, which it cites, does.
