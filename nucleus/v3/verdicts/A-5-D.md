Card: A-5-D
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-A-5-D-gate-2 (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 02974117befc211ed6b0e72c86237bb1c91c2e2d
Mutants: CHILD-NAME-UNCHECKED -> t_damaged_child + a_root_that_names_no_tree + a_chain_reference_is_checked_by_its_writers + chain_damage_reads, NULL-UNCHECKED -> the same four, CHILD-HELD-UNCHECKED -> t_damaged_child + a_chain_reference_is_checked_by_its_writers, CHILD-LOOK-AFTER-LATCH -> t_damaged_child + a_refused_look_marks_before_it_releases, CHILD-FREED-SERVED -> t_damaged_child_freed_after_the_look + t_damaged_child + a_refused_look_marks_before_it_releases, HELD-LAST-ONLY -> t_damaged_child, READ-PARENT-NOT-HELD -> t_damaged_child, G14-FIRST-UNMAPPABLE -> t_damaged_child + a_root_that_names_no_tree + a_chain_reference_is_checked_by_its_writers + has_position_agrees_with_position_id, KIND-NOT-SET-ON-LOAD -> frame_kind_follows_the_page + t_damaged_child + a_pin_that_waited_sees_the_kind, KIND-NOT-SET-ON-CREATE -> t_damaged_child + t_damaged_child_freed_after_the_look, KIND-NOT-SET-ON-REMAKE -> frame_kind_follows_the_page + t_damaged_child, KIND-KEPT-WHEN-FREED -> frame_kind_follows_the_page + t_damaged_child, SITE-UNCHECKED (21 of 21) -> as listed below, GM-OVERFLOW-WAITED -> t_damaged_child, GM-FREED-WAITED -> t_damaged_child, GM-HELD-NOT-LAST -> t_damaged_child, GM-LOOK-MARKS-LATE -> a_refused_look_marks_before_it_releases, GM-LEFT-POP-BEFORE-LOOK -> a_refused_look_marks_before_it_releases, GM-WAITER-SEES-NOTHING -> a_pin_that_waited_sees_the_kind, GM2-NO-CHECK -> a_chain_reference_is_checked_by_its_writers, GM2-REF-XX000 -> a_chain_reference_is_checked_by_its_writers, GM2-DELETE-CHECK-LATE -> gate2_every_tag_parent_held (mine), GM2-ONLY-TAG4 -> UNCAUGHT (NIT 1), GM2-INSERT-RELEASES-FIRST -> UNCAUGHT (NIT 1), GM2-DELETE-RELEASES-FIRST -> UNCAUGHT (NIT 1)
Followups: A-5-D-F2

Second gate, on the replay of e26f5788 (first verdict ad00c42a79b40718ee32e1b301f333e67e66f926, branch keep/A-5-D-r1)
onto 7fbe6e6f910e4f7af365af8830e153b50ecd4ba7. I found no fault in the new code. A-5-D-F1 is closed by 02974117;
A-5-D-F2 stays open. What the first gate judged and the replay did not change I did not judge again.

## Gate run
Scaffold's `fresh-gate.sh`, extracted from a shallow `--no-local` clone of f86dfc0ddad05f0aadc8e3c142731773ee3b1314 (the
script is the same file on 7fbe6e6f and on the scaffold at the start of the run), on the laptop, in the `gate` slot,
under `systemd-run --user --scope`, with `--base 7fbe6e6f910e4f7af365af8830e153b50ecd4ba7`.
- `commit 02974117befc211ed6b0e72c86237bb1c91c2e2d`, `checks passed (5321 files hashed in 4.23 s)`, `2 file(s) matched
  through their eol conversion`. `run-tests: 127 of 127 ok in 1563 s`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: each EXIT=0.
  enforcement-tests SKIPPED (no scripts/ or tools/ change). Last line `GATE EXIT=0`. stderr held one line, `sh: 0:
  getcwd() failed: No such file or directory`, as in the first gate; not traced.
- Three starts before it gave no result, and none of them ran a step to its end: one refused, since the base's scratch
  branch had been deleted after its promotion; one on a test machine (vm-gate) that lost its connection at test binary
  8 of 127, all ok till then; one stopped by a wrong refspec in vm-gate, before the gate began.

## Acceptance
Here, on the tip: "one place: 11 calls, 5 looks", "one look, three writes", "timing words: none", "scope: ok".
`scripts/gate.sh`: the gate run, which holds the crate's tests, clippy, fmt and wasm32. The count of 7 named tests I did
not run as a line of its own: the implementer's log has "listed 7", and each of the seven names failed under some mutant in my run.

## The replay (range-diff)
b190c9dd equals e26f5788. 92a9697e differs from 3dfb17e5 in `chain.rs` and `btree/mod.rs` alone, the two files that
conflicted. The resolution keeps both sides, and equals the first gate's own but for the doc comment of
`ChainRef.first`, which now says that the LPID is unchecked; that is right.

## `chain::of_held` (ab6ded33), by reading
- **When.** The re-insert asks at L1, the delete at D4: after the descent has latched the leaf, before the neighbour's
  latch, the MapLeaf pins and the first mutation. No chain page is latched there at all.
- **Class.** Both callers are gated operations, so XX001 with the mark, made by `fail_stop` while the path is held. A
  sound chain keeps the interim XX000 of A-5-B.
- **Sound stores.** An entry's chain is mapped, and later freed, in the operation that inserts or deletes the entry
  (§6.7), and the cell with first LPID 0 lives only under that operation's leaf latch. L1 and D4 run before any mutation
  of their own operation, so they never meet a chain it has made or freed. A sound first LPID is an Overflow page's
  and so none of the path's.
- **Other callers.** `check` and `read_chain` reach the LPID through `follow`, which asks `lpid::key`. The sweep's
  `no_chain` and the prune look at the tag only. The build takes LPIDs from the allocator. No caller is left without a check.

## Tests of my own (test machine; `~/.cache/nv3-review/A-5-D-gate-2/gate2_ref.rs`), both green on the tip
- `gate2_every_tag_parent_held`: tags 4, 5 and 8, eight first LPIDs, hot and cold, insert and delete, in a tree where the
  delete holds the parent too. The class, the mark, no LPID taken, no mutation, no latch after the leaf's; hot, nothing
  on the path at the refusal is released before the mark.
- `gate2_sound_is_not_refused`: 60 random histories whose chains are built after merges gave pages back; 360 re-inserts
  and deletes of sound chain entries, none answered XX001.

## A-5-D-F1's tests (02974117)
`a_pin_that_waited_sees_the_kind` is deterministic: the loader stands in its hook, after the read and before the frame is
Resident, until the second thread has counted its pin on the Loading frame; from there that pin has one way on, the one
the mutant changes. Run alone: 4,000 of 4,000 green (half with 24 at once), and with GM-WAITER-SEES-NOTHING 600 of 600 red.
`a_refused_look_marks_before_it_releases` catches the other two mutants that the first gate named.

## Mutants (test machine, `vm-rc=0`; one build with run-time switches, unmutated run green, no build failure, no hang)
Line numbers of the tip. `t_damaged_child`: read 285, 294; write 348, 363; check 151, 305, 320; delete 624, 646; pack 766, 776.
`t_damaged_child_freed_after_the_look`: read 296, write 370, check 154, delete 664, pack 783.
`a_root_that_names_no_tree`: read 211, write 310, check 122. `chain_damage_reads`: chain 230.
`a_chain_reference_is_checked_by_its_writers`: chain 143.
GM2-DELETE-CHECK-LATE also fails the committed test, but only because my mutant asks a lone leaf for a neighbour, so I do
not count that.

## Notes
- NIT 1: the committed test of `of_held` has tag 4 only and does not watch the releases. The code has no branch on the tag
  and marks in `fail_stop`, so nothing is wrong; A-5-C and A-5-E replace these two answers and should bring tags 5 and 8.
- NIT 2: `lpid.rs` says "A page of a chain is asked N1 alone too"; `of_held` asks N2 as well for the first page. Its
  invariants do not name `a_chain_reference_is_checked_by_its_writers`.
- NIT 3: `a_pin_that_waited_sees_the_kind` hangs, and does not fail, if the first `check` ends before it loads a child.
- For A-5-C: `of_held` does not look at `len`. A delete of an entry whose `len` no chain has (§6.7: XX001) answers the
  interim XX000, as on the base. The free must refuse it by `overflow::pages`.

## Follow-ups
**A-5-D-F2** (source, older than this card, not blocking; carried over from the first verdict, read again on this tip). A
parent that names one child twice, once before the last cell and once in it: a delete that packs its right-most child with
the left neighbour meets `Internal`, "the pack step's right page is not the child after its left page", in `pack::make`.
That is damage reported as an engine fault (§9.2; §5.3 "Neighbours"). It comes before the first mutation and the store is
marked either way; only the class is wrong. Repair: XX001 there, with a test (height 2, three leaves, the last cell made to
name the first leaf, then a delete in the right-most leaf).

## Unmeasured
Instruction counts; the first gate's random judge on this tip; page sizes other than 4096 in my tests; the merge with
A-5-E, A-7b-B and SCALE-2B.
