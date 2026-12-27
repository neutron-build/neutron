Card: B-1c-D
Class: core
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code, but the follow-ups it closes are those of its own verdict B-1c-A, and some of the tests are its own
Date: 2026-12-27
Gate-exit: GATE EXIT=0
Commit: f75561ab34367f2681664443c8109eaee7fdd51e
Mutants: none of the gate's own (reading left no doubt that a run could settle); the author's table was read, not run again
Followups: none

## Verdict in brief

B-1c-A-F1 to F3 are closed, and I found nothing new broken. No public signature changed, so B-1b-A and B-1c-B can build on it.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit f75561ab34367f2681664443c8109eaee7fdd51e`, `fresh-gate: base 6a6c9851ca6544425c16d5cf1bf4e6f05020a76d`, `fresh-gate: checks passed (5570 files hashed in 2.26 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 188 of 188 ok in 427 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## What was checked

- **The lost section (F1), on every path.** The fields drop in this order: a panic's mark, the lost section's mark, the sequencer, `outer`, the lost section's broadcast, a panic's broadcast.
  - *An early return or a `?` after the draw:* the lost section's mark and broadcast act.
  - *A panic:* the panic's mark is the first, so the lost section's does nothing and the panic's broadcast follows. If `outer`'s own drop panics, the fields behind it still drop, so the broadcast is made.
  - *A failed append:* the store marks with the error's class before it drops the section, and broadcasts after it. The class stays and there is one broadcast.
  - *`committed`:* both guards stand down before anything is let go. Without a drawn ts they were never armed.
- **The flag in `Timeline`: no sleeper misses its wake-up.** `Poison::mark` is one compare-exchange, so exactly one caller learns that its mark was the first, and that one broadcasts.
  - *Another mark first:* the lost section leaves the broadcast to that mark's maker. Every maker broadcasts after its mark, and a sleeper looks at the mark under its place's mutex, which the broadcast takes.
  - *The lost section first:* the flag is set before the sequencer is let go, and its own drop broadcasts after `outer`.
  - *Two lost sections:* the second could take the flag of the first only if it drew a ts after the first let the sequencer go. `append_admitted` looks at the mark before the draw, so the commit path cannot do that. Even then one broadcast follows the mark, made by the second one.
- **SECTION-MARK-LATE has one catcher:** enough. `a_lost_section_marks_before_it_lets_go` looks at the sequencer's release itself and depends on no schedule.
- **`range` (F2)** leaves out `Ok((_, Own::Nothing))` alone. The unit test feeds the filter that `range` uses, with an error between two rows.
- **The six test gaps (F3)** are closed. My texts kept their meaning. That `a_draw_is_not_given` now ends with a stopped store follows from F1. The hook in `land` is under `cfg(test)`.
- **`Waits::stop`** is split into the mark and the broadcast and does what it did.

NIT: the comment on `lost_marked` says that it is read on the thread that wrote it. That holds for the commit path, by the WAL's look at the mark, and not by the type.

## Not run

No sandbox job. The author's 12 mutants, their census and the every-schedule forms are taken from the report.
