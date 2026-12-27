Card: B-2b-C
Class: core
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code, but the follow-ups it closes are those of its own verdict B-2b-B, and some of the tests are its own
Date: 2026-12-27
Gate-exit: GATE EXIT=0
Commit: 0fe36a20e734f4c875962e24f60cd88b00b049eb
Mutants: none of the gate's own (reading left no doubt that a run could settle); the author's table was read, not run again
Followups: none

## Verdict in brief

B-2b-B-F1 to F4 are closed, and I found nothing new broken. No signature, mutex order, walk or search changed.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit 0fe36a20e734f4c875962e24f60cd88b00b049eb`, `fresh-gate: base 6a6c9851ca6544425c16d5cf1bf4e6f05020a76d`, `fresh-gate: checks passed (5570 files hashed in 2.18 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 188 of 188 ok in 402 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## What was checked

- **A mode held already (F2).** The ruling is right by C-T0 §6.1: a held mode is recorded once, with the seq of its first acquisition, and a txn's own modes never conflict with each other. By §6.3 only a request that cannot be granted queues, so a queue of others does not concern it. Both stages look at the object under the mutex that guards it there. The new look adds no record, makes no room and does not ask the rule, so one `release` lets the mode go. A stronger mode that is held does not count as the asked one: the rule decides, as before.
- **`Broken` before the new look in stage B:** agreed. A session that already waits and asks again breaks an invariant, whatever it holds.
- **Poison and cancel.** Stage B still looks at them first, so a holder that asks again gets the cancel's error if the object has a queue, and the grant if it has none. The docs now say so.
- **Release while unwinding (F1).** The assertion keeps its force for every thread that is not panicking. I repeated the search over `queue.rs`, `graph.rs` and `mod.rs`: that assertion is the only one on the path, and the three `unwrap`s are test code. The author's list of the calls is complete as far as I followed it.
- **CANCEL-BEFORE-SEARCH:** the author is right and my text was wrong. The search assigns `Deadlock` without looking at `why`, so reading the cancel earlier changes no answer. Their text, which skips the search once a cancel was seen, is the faithful one, and `a_cycle_comes_before_the_cancel` catches it.
- **The tests I wrote (F3, F4)** kept their meaning. The join's every-schedule form is in the plain suite, as it must be, since the sampled one does not reach its case.
- **`Released`'s hook** gets the type's name of the released mutex. `a_release_follows_the_mark` ignores it and is as strong as before.

## Not run

No sandbox job. The author's 14 mutants, their census and the ignored every-schedule forms are taken from the report.
