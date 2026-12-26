Card: A-7b-F2
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 645a8003-527f-423e-b2d2-6909d3cb97fc (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor any commit of the branch
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 5062308f6e1be43706b9bb995c6c3e7d26d8c12c
Mutants: all on test machines, `lib`, `free_set` and `home_race` run, each built. The card's 7, all caught: COUNT-READ-AFTER-LOOP -> free_set_writes_beside_growth | WRITE-NO-MARK-CHECK -> stop_between_image_writes | NAMED-TWICE-ACCEPTED, UNNAMED-DROP-ACCEPTED -> a_slot_is_named_once | DOUBT-NO-GROW, SETTLE-SKIPS-LAST -> doubt_in_the_grown_file | HOME-CHECK-UNLATCHED -> current_homes_race (execution 99). A-7b-E-F4's 4, all caught: G-HOMES-SKIP-BUSY, G-LATCH-WAIT-NO-MARK -> current_homes_busy_latch | G-HOMES-PIN-KEPT -> current_homes_keep_no_pin | G-HOMES-BEFORE-WALK -> current_homes_busy_latch, current_homes_race. The gate's own 9: H-MARK-AFTER-WRITE -> stop_between_image_writes | H-NAME-REFUSED-CLEARS, H-UNNAME-REFUSED-SETS -> a_slot_is_named_once | H-DOUBT-GROWS-SHORT, H-SETTLE-FIRST-LENGTH -> doubt_in_the_grown_file | H-LOOK-SHARED -> current_homes_race (execution 99) | H-HOMES-BEFORE-ROOT -> current_homes_busy_latch | H-MARK-FREESET-ONLY UNCAUGHT, H-NEXT-LPID-AFTER-LOOP UNCAUGHT (both A-7b-F2-F1; also by ck_map, ck_step2, ck_unit, ck_race, ck_order, fs_race, fs_unit)
Followups: A-7b-F2-F1

## Verdict in brief

The tests pin what the verdicts of A-7b and A-7b-E asked for, and each fails with its mutant for the reason it names. No assertion is weakened, and `src/` gains only a `#[cfg(test)]` module. Two mutants of mine next to the card's survive. The product is right in both places; one tests-only follow-up closes them. Judged: the difference from 847a9f79ac6a1a5d45d1d5dc2fe6dfc0d0496e3b (A-7b-F1) only.

## Gate run

On this host, in the `gate` slot: `fresh-gate.sh` extracted by a shallow `--no-local` clone of scaffold f86dfc0ddad05f0aadc8e3c142731773ee3b1314. The run started later, on a newer scaffold: `fresh-gate: commit 5062308f6e1be43706b9bb995c6c3e7d26d8c12c`, `fresh-gate: base 7fbe6e6f910e4f7af365af8830e153b50ecd4ba7`, `fresh-gate: checks passed (5310 files hashed in 6.58 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 125 of 125 ok in 3294 s`. Every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Stderr held one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`. One run to its end; the flaky `t_alloc_restart_pool_floor` (A-4a-F-F3) did not fail in it. I queued the run once before and stopped it in the queue, before it started, to correct its CPU weight.

**Merged tree.** The scaffold is now 6f9c89405cf512cb82ac2afc5b4317a988482f43, with A-7b-F1 in it. The trial merge is clean and changes the card's three files only. On a test machine `lib` (14), `free_set` (18), `home_race` (8) and clippy with all targets pass on it, and ruling 5's counts are the same, 3 and 2. The rest of the suite was not run there.

## The card's questions

- **Does `stop_between_image_writes` mark in both phases?** Yes: at writes 1 to 4 in the map phase, at 5 to 7 in the free set. WRITE-NO-MARK-CHECK is seen at the fifth only. In the map phase the allocator checks the mark between two writes, so a mark made during a write is always seen there first. Hence the first survivor below.
- **Can ruling 5's count be above 0 while the two never meet?** Not in these runs. A probe in the product noted who was at `set_older_entry` for X and who at X's `set_entry_locked`: in both executions counted, both were. By reading, nothing else latches MapLeaf 0 between the walk's end and the reset of `past`.
- **Does the count watch what catches the mutant?** Yes. With HOME-CHECK-UNLATCHED and the scenario's errors counted instead of stopping the run, 10 of 1,000 executions break: 4 on X (image 3 has its old content), 5 on Y (the freed page is mapped again), 1 on a slot that nothing names. Execution 99, which the test reports, is one of Y's.
- **Did `freeimage.rs` change in its test module alone?** Yes, 28 lines added at the end, none removed.

## Assertions, scope, Acceptance

- The six lines removed in the diff are an import, a clone, a doc line and three that widen the array of counts from 2 to 3. No check went.
- **Scope:** `scope: ok`, in the clean worktree. A-7b-E-F4's two tests in `home_race.rs` are the orchestrator's amendment.
- **Acceptance:** `free_set` 18, `home_race` 8 (as amended), `a_slot_is_named_once` in the 14 of `lib`, all on a test machine; `cargo fmt --check` rc 0; the last line is the fresh gate.
- **A-7b-E-F4** (a) to (d) are each covered, (b) as a deadlock the harness reports, not a hang.

`NIT: current_homes_race counts X's meeting alone, while half of the mutant's hits are on Y's free at MapLeaf 1. A second count for MapLeaf 1 (14 raw events on this seed, the setting of Z's home among their possible causes) would say more after a change of the schedule.`
`NIT: the doc of stop_between_image_writes says "in the map phase and in the free set, at each write"; that holds for the stop, not for the mutant (above).`

## Follow-up

**A-7b-F2-F1** (tests only; class gap; before A-7c-A merges, or in the next card that edits `free_set.rs`). Two rows. (a) The store is stopped after a map page's slot was taken and before its write: mark in the slot hook, which fires after the allocator's last check. Then no write follows. Mutant H-MARK-FREESET-ONLY: `write_image_page` does not check, and `step2_free` checks before calling it. (b) A page is made during the first FreeSet write: the answer's `next_lpid` stays the one the bitmap covers. Mutant H-NEXT-LPID-AFTER-LOOP: `next_lpid` is read again for the answer. My scratch tests `gate_stop_after_slot` and `gate_new_page_beside_writes` pass on the tip, and each fails with its mutant; they can be taken over. The product is right in both today.

## Not run

The whole crate on a test machine (the implementer's run and the fresh gate cover it); the two survivors against the rest of the crate's tests; the wasm32 build outside the fresh gate; other seeds; Miri and sanitizers. `home_race` took 701 s of wall time in the fresh gate on the loaded host and about 60 s on a test machine; I did not compare that with the base.

Evidence: `~/.cache/nv3-review/gate-A-7b-F2/` (`fresh1.out`, `mutA.out`, `mutB.out`, `n1.out`, `n2.out`, `n3.out`, `scratch.out`, `merged.out`, `kit/`, `scratch_free_set.rs`, `scratch_home_race.rs`).
