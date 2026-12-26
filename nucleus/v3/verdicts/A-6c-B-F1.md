Card: A-6c-B-F1
Class: test
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent, Claude session ebf117a2-613c-4151-8f01-8718bc74388f (Opus 5.6), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the tests
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 49cc5814ae66360deb3bb7689bc8bbfded1a4f47
Mutants: PUBLISH-LOCKS-QUEUE, CLAIM-LOOKS-AT-THE-STOP, PUBLISH-WAKES-INSIDE, POSITION-LOOKS-AT-THE-STOP, PUBLISH-TWICE-IN -> every_entry_is_a_leaf, t_append_section_leaf | CLAIM-OF-NOTHING-LOOKS, PUBLISH-OVER-A-HOLE-LOCKS, SNAPSHOT-LOOKS-AT-THE-STOP, PUBLISH-ASKS-THE-ENV, CLAIM-ASKS-THE-ENV -> every_entry_is_a_leaf | ENV-UNSEEN -> t_append_section_leaf | G-KEEP-LOOKS-EARLY, KEEPS-AFTER-TAKE -> keep_decided_under_latch | the gate's own: GG-KEEP-LOOKS-EARLY (the first gate's exact edit) -> keep_decided_under_latch | SNAPSHOT-ORDER-INSIDE, PUBLISH-SECOND-POP-LOOKS -> every_entry_is_a_leaf | KEEP-IN-A-LATER-HOLD -> kept_home_race (image_list) | REFUSAL-LOOKS -> UNCAUGHT (A-6c-B-F1-F1)
Followups: A-6c-B-F1-F1

## Verdict in brief

Both tests judge what their follow-ups asked for. The tracker now counts inside all five places that lock the append section. One path stays unlooked at: a reservation that is refused inside the section. The product is right there; the gap is a small test, not a reason to hold the card.

## Gate run (test machine)

`fresh-gate.sh` run on a test machine by `vm-gate`, with `--base` by hash. (My laptop run never left its queue; I stopped it and it is no result.)
`fresh-gate: commit 49cc5814ae66360deb3bb7689bc8bbfded1a4f47`, `fresh-gate: base 0f9d8a27b52bd4d3c1888cd63af1ff2fca016672`, `fresh-gate: checks passed (5323 files hashed in 1.91 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 128 of 128 ok in 919 s`, every step EXIT=0, `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`. btree_floor passed, so the known row A-4a-F-F3 did not show.

## 1. The append section

- `Section` is private to `src/wal/writer.rs` and is locked at five sites: `reserve`, `write_ready`, `publish`, `snapshot`, `position`. The tests enter each. The claim: with a flight, with none, after the stop. The publish: over a hole, of one flight, of two.
- The flag is set by the guard that `mutex_lock` gives for the type named `wal::writer::Section` and cleared by its drop. Each step also asserts its number of entries, so a renamed type or a tracker that sees nothing fails.
- `Flagged` counts every `Env` and file call. The hook that writes the next flight runs inside `write_at`, which is outside the section.
- **Left out:** the refusals inside `reserve`: a `Chunk` after its marker, a marker of no open transaction, a refused place. REFUSAL-LOOKS takes `queue` there; `wal_leaf`, `wal_writer` and `wal_race` pass.

## 2. `keep_decided_under_latch`

- E6 stands at `MapLeafRefLatching`, before the MapInner's latch, until `MapBuilt` of the same MapLeaf, which fires after M5's hold. It then ends before the map phase goes on. The order is asserted by three events. Nothing in it waits by time, and every wait ends when a thread does.
- It fails for the right reason: the old home is `Used`, and is not the slot of the MapInner's page.
- The author's G-KEEP-LOOKS-EARLY was made from the verdict's words. The first gate's own edit, read from that session's transcript since its trees are gone, takes the epoch from the list's image and not from the old ref. The test catches both.
- The test pins one side: the decision is not made before the hold. The other side, a decision in a later hold than the one that sets the ref, passes this test and is caught by `kept_home_race`. Together they pin the rule.
- 200 of 200 runs alone and 200 of 200 with eight at once.

## 3. Mutants

In the header. All ran on test machines (`vm-rc=0`) on an extract of the commit; the unchanged tree there: `wal_leaf` 2 passed, `ck_map` 35 passed. No failed build is counted as a catch.

## 4. Scope

Two test files, both in Touch only. Nothing in `src/`.

NIT: `tracker_is_live` judges four of `Flagged`'s calls; the others count by the same line, unjudged.

## Follow-ups

**A-6c-B-F1-F1** (class test, tier P; A-7c-B can take it, since it adds entries to `every_entry_is_a_leaf`). *A refused reservation is not looked at.* Add to `every_entry_is_a_leaf` a `Chunk` after its transaction's `CommitMarker` and a `CommitMarker` of no open transaction: one entry each, 0 calls inside. Mutant REFUSAL-LOOKS: `self.check()?` before each of those two refusals in `reserve`.

## Not run

Miri, the sanitizers, the tests executed on wasm32, macOS; the Acceptance lines through `run_card`.
