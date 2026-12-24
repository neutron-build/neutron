Card: A-4b-B-F1-F1
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent, Claude Code session 55ecdb2c-4cf5-41bf-a382-634e3266f41c, launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the gate of card A-4b-B-F1-F1; it wrote neither the card nor the code
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: be43b5cfe0a802100688634598494e567d5ce758
Mutants: HEIGHT-SKIP-ANY-ORIGIN -> sweep_step_marks_on_its_rules_error, HEIGHT-SKIP-POISONS -> sweep_step_marks_on_its_rules_error + sweep_step_skips_a_tree_past_the_height_bound, HEIGHT-SKIP-BY-CLASS -> sweep_step_marks_on_its_rules_error, G-SET-ONLY-NOT-HEIGHT -> sweep_step_marks_on_its_rules_error, G-OR-RULE-FAILED -> sweep_step_marks_on_its_rules_error, G-CASCADE-SETS -> sweep_step_skips_a_tree_past_the_height_bound, G-DESCENT-SETS -> sweep_step_skips_a_tree_past_the_height_bound, G-SET-BEFORE-THE-CALL -> UNCAUGHT by the card's tests (gate probe only; no reachable state differs, finding 2), G-FLAG-OUTLIVES-STEP -> UNCAUGHT by the card's tests (gate probe only; not a small edit of this code, finding 2)
Followups: none

I found no fault. A sweep step now ends without the mark for its own descent's height bound alone.

**Gate run.** The scaffold's `fresh-gate.sh`, from a shallow `--no-local` clone of scaffold 9c7dcbe12fa0514c57955a5e553552f348ec2ddf. Its lines: "commit be43b5cfe0a802100688634598494e567d5ce758", "base 9c7dcbe12fa0514c57955a5e553552f348ec2ddf", "checks passed (5261 files hashed in 3.24 s)", "2 file(s) matched through their eol conversion". Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface: `EXIT=0`. enforcement-tests: `SKIPPED (no scripts/ or tools/ change)`. Literal last line: `GATE EXIT=0`.

**Scope.** +33/-11 in `src/btree/sweep.rs`, `src/btree/mod.rs` and `tests/btree_space.rs`, all in Touch only. The changed lines are the card's patch. No `unsafe`, `allow`, dependency or non-test `unwrap`/`expect`/`panic`.

## Findings

1. **Every way an error leaves `step`** (read in `sweep.rs`, `op.rs`, `write.rs` and `pack.rs`'s callers; P = also run by a gate probe on the tip).
   - Before the operation (the poison check, a token at cascade level 1 or 0): neither reaches the predicate.
   - `begin`, `route_key`, `fence`, `latch_right_after`, `pin_mapleafs`, a restart's own load, `pack::step`: none makes a `HeightBound`, so all mark. The only two sources under a gated operation are `descend` (`write.rs:320`) and `insert`'s root split (`:463`), which a sweep step never calls.
   - The descent of a leaf step or of a cascade step: unmarked, flag false. (P)
   - The rule's error of any kind: `inspect_err` sets the flag and `?` leaves at once. `run_skipping` has no path from an `Err` to another attempt, so no success and no retry follows a set flag. XX001, `PoolStarved` and `HeightBound` all mark, and the caller gets the rule's own error unchanged. (P)
   - `check_marks`: `Invalid`, marks, needs no flag. `cascade_step` calls no rule.
   - A rule that succeeds, then a restart for a cold MapLeaf: if the retry's descent passes the bound the step is unmarked, its token kept; if the rule's second call answers `HeightBound` the store is marked 53200. (P, both)
   - A rule that panics: the predicate is never asked. The gate's drop marks XX000, the token is as it was, the next step answers `Stopped`. (P)
   - A rule that failed earlier: that store is marked, so its next step is `Stopped`. The same rule on a second store gets a new flag, and that store's leaf-step and cascade-step descents past the bound are unmarked. (P)
   - The `Cell` is a local of `step`, so no later step, nested step or other thread can see it.
2. **Mutants.** Each on its own fresh `git archive` extract, `cargo clean -p nucleus-store`, then all of `btree_space` (28 tests and 4 gate probes; control 32 passed). The three of the card fail exactly the tests the card names among the 28. Six are mine, and two of them only my probes catch:
   - G-SET-BEFORE-THE-CALL (the flag set before the rule is called) differs only if a descent passes the bound after an earlier attempt of the same step did not. An open's bound is fixed, and an insert that would grow a tree past it fails and poisons (`write.rs:463`), so only the test-only bound call reaches it. No test is owed.
   - G-FLAG-OUTLIVES-STEP (a thread-local flag never reset) is a rewrite, not a slip of this code.
3. **Acceptance.** Lines 2 to 4 run alone on a fresh clone of the tip: exit 0 each, "28 passed; 0 failed", "the error's origin is asked: ok", "scope: ok". Line 1 alone was stopped by the two-hour limit on background commands, most of it spent waiting for a slot, with 18 suites ok and none failed; I did not repeat it, because the fresh gate's `cargo test -q --workspace` holds that crate and passed. Line 5 is the fresh gate.

NIT: the implementer's remark is right. `sweep.rs`'s header (`:75-78`, "a `StoreError::HeightBound` met before any mutation as it is, marks nothing ... every other error ends through `Pool::fail_stop`") and the fail-stop table's `sweep_step` row (`btree/mod.rs:359`, "a [`StoreError::HeightBound`] met before the operation's first mutation marks nothing") are now too wide: a rule's `HeightBound` is also met before any mutation, and it marks. `GcStep::marks`' doc, `sweep_step`'s own `# Errors` and the code are right, so nobody who implements the trait is misled. No card of its own. A-5-B can carry it: say "met by the step's own descent" in both places. It edits the table already (its Work 10); its Limit 1 allows `sweep.rs` "ruling 7's refusals only", so the card needs one clause added for the header, and it is still a draft.
NIT: the header's mutant list (`sweep.rs:81-82`) does not name HEIGHT-SKIP-ANY-ORIGIN; the same edit can add it.
NIT: `btree/mod.rs:574` is longer than its neighbours; it is the card's text.
