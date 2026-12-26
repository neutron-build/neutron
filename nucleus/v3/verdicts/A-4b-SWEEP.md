Card: A-4b-SWEEP
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-A-4b-SWEEP-gate (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 1d4c6221b14e2b1c897bdabd09cd75136f62a4ec
Mutants: BASE -> sweep_beside (3 tests) + sweeps_beside_a_merger_and_a_writer + a_page_merged_away_is_no_damage, FENCE-REREAD -> the same five, FENCE-REREAD-FINISH -> the same five, FENCE-REREAD-JUNCTION -> a_pass_misses_no_entry_beside_a_junction_walk, FENCE-DONE-BY-PATH -> no_pass_misses_an_entry_in_any_order, FENCE-LOST -> sweep_beside (3 tests) + row_i_space_height_4 + 2 more, JUNCTION-SKIP -> a_pass_misses_no_entry_beside_a_junction_walk + 6 of btree_space, CASCADE-ONE-LEVEL -> a_pass_misses_no_entry_beside_a_junction_walk + row_i_space_height_4 + more, COLD-PIN-KEPT-W -> the_last_cold_pin_goes_before_the_next, COLD-PIN-KEPT-R -> the_last_cold_pin_goes_before_the_next, G-FENCE-PARENT-ONLY -> sweep_beside (3 tests) + sweep_race + cold_child + btree_space, G-FENCE-HIGHEST -> a_pass_misses_no_entry_beside_a_junction_walk + row_i_space_height_4 + sweep_resumes_at_the_lowest_fence, G-END-AFTER-FENCE -> sweep_rule_sees_the_entry_at_the_fence + 5 or more of btree_space, G-REREAD-AT-ROOT -> sweep_beside (3 tests) + sweep_race + cold_child, G-REREAD-UNLESS-END -> sweep_beside (3 tests) + sweep_race + cold_child, G-FENCE-OF-POSITION -> sweep_race + cold_child + btree_space (sweep_beside hangs), G-EMPTY-R-TO-FENCE -> UNCAUGHT (equivalent: with a right sibling the step's fence is that separator)
Followups: A-4b-SWEEP-F1

I found no fault in the code. The one follow-up is words for the spec.

## Gate run
fresh-gate.sh run on a test machine by vm-gate: commit 1d4c6221b14e2b1c897bdabd09cd75136f62a4ec, base
e79342f2887fc477a414864e352b0a9e463b2082. `run-tests: 161 of 161 ok in 1116 s`; test, clippy, fmt, deny, wasm32, relbuild,
core-paths-selftest, api-surface-selftest, api-surface: each EXIT=0; enforcement-tests SKIPPED (no scripts/ or tools/ change);
`GATE EXIT=0`, `vm-rc=0`. So the whole crate has now run on the tip, not only on the first commit.
Acceptance lines without cargo, on the tip: "timing words: none", "scope: ok". The three test-count lines I did not run as
lines of their own; their files ran in the gate run and in mine.

## The proof by cases
Read against the code, and I agree with it. The points it hangs on:
- **The fence is `L`'s upper bound, and stays so to the step's end.** It is read with the whole path latched. The separator to the
  right of `L` changes its key only in a pack of `L` with the next leaf, which needs `L`'s latch. A pack of inner pages above
  moves that separator to another page or level, with the same key. So the release above `P` does not matter.
- **Between steps only keys count.** Merges, splits, a reused LPID, growth and shrinking move entries between pages, none
  across a key. A cascade level that no longer fits the height names the root or a wrong page to pack, never a wrong place.
- **A restart** writes no token, and the next attempt descends anew.
- **An insert** below the place cannot be at or below the watermark (§10.1).

**Never ends, goes back, or takes too much?** No.
- The place after a step is never before the place it had, with one harmless exception: when a junction walk reaches the leaf, the
  place goes from the fence back to "after `x`", as §10.4 says. Between `x` and the fence only entries inserted since can lie, and they are above the watermark.
- That walk needs a pack that moved cells each time, so a sweep goes round again only as long as others keep emptying pages. The base is the same.
- The fence decides where a step starts, not what it removes. The rule alone marks entries.

## My judge, on 1d4c6221 (not committed: ~/.cache/nv3-review/A-4b-SWEEP-gate/, gate_sweep.rs)
- **Random histories**, pages of 4096 bytes with keys up to 334 bytes, one frame above §5.4's minimum, trees of 1 to 5 levels, half of
  them built page by page with short pages. One to three sweeps at two watermarks, beside runs of deletes near the sweep's place,
  inserts and evictions, between the steps and inside their restarts. Two rules: everything at or below the
  watermark goes, or all but each key's newest version, with the state carried from step to step.
  Judged: nothing the rule marks is left; the tree equals a model exactly; no entry is given twice; the place
  does not go back; the sweep ends; check, page leaks, no mark. In quiet trees the token's fence equals the path's at every cascade.
  6,000 seeds, 11,324 passes: 0 wrong. 3,000 seeds more with empty leaves in the trees, 5,638 passes: 0 wrong.
- **Real threads:** two sweeps and three writers whose deletes merge pages, 135 frames for a tree of 579 pages, 40 runs: 0 entries left.
- Both see the fault: FENCE-REREAD fails the judge in 600 seeds and the threads within their first two runs.

## Other walks
I read them for the same fault and found none the card's table lacks.
- `seek_ge` goes on from a key, the bound of the leaf it read under overlapping latches.
- A delete's pack of inner pages keeps a key and a level: another page there costs space, no entry. The page at that level is
  always an inner page, so its "met a leaf" error cannot come from a change of height.
- A chain's reader keeps an LPID; the registered snapshot protects it. A compare or a free holds the entry's leaf.
- The checkpoint's data phase goes by frame number. A dirty page leaves its frame only written and recorded, and a frame with a write
  in flight is left to its evictor, so a page that moves behind the walk is not lost.
- `check`, `pages` and `Directory::open` keep LPIDs and are for a quiet store (A-8).

## The older tests
`btree_space.rs` and `write_guard_first_change.rs` change only where a `Cascade` is written, and gain a field to compare: no assertion is
weaker. The fences are right: the values compared with a token's equal what the code read, the path's own fence in a quiet
tree; the three tokens made by hand stand in the tree's last leaf, whose fence is "tree end". `cold_child.rs` is stricter: a sweep may no longer leave entries.

## A-7b-N-COLD-F1: closed
Without the drop in the writers' restart, or in the reader, `the_last_cold_pin_goes_before_the_next` fails.

## W7: shown
A delete beside a sweep does break I-SPACE's leaf clause. A packed tree of 8 leaves (U 4052, F_PACK·U − C_max 3024), a sweep, and after its fourth step
deletes in the first leaf, which it has passed: the finished sweep leaves that leaf at 1,252 bytes with 0 skips. It is above
U/4 (1013), so the delete does not pack it, and it is no rightmost child. Without the deletes only the rightmost leaf is short.

## Follow-ups
**A-4b-SWEEP-F1** (PRE-RELEASE; spec words, for S-OMEGA). S-STORE §10.4 still leaves the fence out of the token's list, though its
"from `f`" is what the code now does: take W1 to W6. I-SPACE (§11) should read "no concurrent inserts or deletes" (W7).

## Mutants
The card's 9 and the base's own code, and 7 of mine (G-), each on the four changed test files, `write_guard_first_change` and my judge
(the base's code on `sweep_beside`, `sweep_race` and `cold_child`).
More tests catch them than the card's table lists. My first run of BASE was green because cargo had not rebuilt it; it does not count, and the run after it is the one above.

## NIT
Three comment lines are over-long: `btree/mod.rs` (`Cascade`), `sweep.rs` (`junction`), the head of `cold_child.rs`.

## Not run
UNMEASURED: page sizes other than 4096; how often a real load met the fault; the cost of the fence's copy in the token; the
other test files against the mutants.
