Card: A-7b-E
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session ed6fd3cb-2936-45b4-a134-212c9ccdcc1e (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor any commit of the branch
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 5bd609bc478c0ab903195a0333814ac2a4dbbcc5
Mutants: all on a test machine. The card's 14, `free_set` and `home_race` run, all caught: HOME-CHECK-UNLATCHED -> home_race (its harness fails at 6 s; one test) | HOME-OVER-NEWER -> current_home_kept, homes_no_image_took, row_i_free_exact, two of home_race | HOME-OVER-FREED -> current_home_kept, row_i_free_exact, one of home_race | STALE-HOME-KEPT -> current_home_kept, hot_pages_keep_no_stale_home | STALE-CLAIM-KEPT -> current_home_kept, hot_pages_keep_no_stale_home, late_free | HOME-NOT-SUPERSEDED -> hot_pages_keep_no_stale_home | LISTED-HOME-BY-SLOT -> open_home_slot_reused | DOUBT-NEVER-FREED -> homes_no_image_took, hot_pages_keep_no_stale_home | DOUBT-FREES-NAMED -> four of free_set, two of home_race | DOUBT-FREES-SUPERSEDED -> current_home_kept, hot_pages_keep_no_stale_home, row_i_free_exact, one of home_race | DOUBT-FREES-PENDING -> three of home_race | LISTED-HOME-LOOKED-AT -> late_mapleaf_supersede | OPEN-HOME-FREED -> open_home_left_to_step6, open_home_slot_reused | SETTLE-LATE -> homes_no_image_took. The gate's own 7 at the meeting points: G-HOMES-PARENT-UNDER-LEAF -> two of latch_scope, one of each scratch probe | G-LATCH-WAIT-NO-MARK -> scratch home_scope | G-HOMES-SKIP-BUSY UNCAUGHT by free_set and home_race, caught by scratch home_scope (A-7b-E-F4) | G-HOMES-PIN-KEPT UNCAUGHT by free_set and home_race, caught by scratch meet_pins (A-7b-E-F4) | G-HOMES-BEFORE-WALK UNCAUGHT by free_set and home_race, caught by scratch home_scope (A-7b-E-F4) | G-SEAM-PARK-ONLY UNCAUGHT by free_set and home_race, caught by scratch meet_seam; a test seam only | G-SETTLE-NO-MARK UNCAUGHT, harmless (section 4)
Followups: A-7b-E-F1, A-7b-E-F2, A-7b-E-F3, A-7b-E-F4

## Verdict in brief

Second gate, of the replay only. The first verdict (ff99f6c2343937e3df29cdd92e2c06f94004671a, kept at `keep/A-7b-E-r1`) judged the card whole, on f7fc938325cf06886cf17dde10ce24e7d245e8a8. The replay changes one line, and the line is right. I found no place where this card and the code merged meanwhile break each other's rule. The three follow-ups stand; a fourth, tests only, is new.

## Gate run

On this host, in the `gate` slot: `fresh-gate.sh` of scaffold f86dfc0ddad05f0aadc8e3c142731773ee3b1314, extracted by a shallow `--no-local` clone. `fresh-gate: commit 5bd609bc478c0ab903195a0333814ac2a4dbbcc5`, `fresh-gate: base f86dfc0ddad05f0aadc8e3c142731773ee3b1314`, `fresh-gate: checks passed (5309 files hashed in 6.36 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 124 of 124 ok in 1628 s`. Every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Stderr held one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`.
A first start was killed by my own shell's limit of 30 minutes at 102 of 124, with nothing red; it is no result. The scaffold was still f86dfc0d when I wrote this.

## 1. What the replay changed

`git range-diff 6919725e..f7fc9383 f86dfc0d..49113137` answers `=` for both commits. The rest is 5bd609bc: one line in `Pool::set_open_home_for_tests` (`cmap.rs`, `test-hooks` only). The closure takes the point and hands it to `Pool::map_seam`, word for word as the other callers of a map latch do. The park still goes to the hook, and request, grant and release now reach the probe (`meet_seam`). No product code changed.

## 2. Where the card meets the code merged meanwhile

- **A-4c, the mark in the latch's wait.** The card adds one blocking wait to product code: the MapLeaf's latch in `set_older_entry`. It goes through `Pin::latch_exclusive`, so the mark is in its predicate and the broadcast's walk reaches it. The checkpointer holds no other latch, no MapInner and no gate there. Errors under the latch are raised before it is released. An error of `set_current_homes` or `settle` leaves through `after_nothing`, which broadcasts.
- **A-4c-B, the tracker.** `EvictOldHome` reaches the probe through `fire`, and the tracker passes over it. The order "MapLeaf, then allocator mutex" does not arise: the supersede comes after the latch is gone. The committed `latch_scope` already sees a wrong order in `set_older_entry` (G-HOMES-PARENT-UNDER-LEAF).
- **The map latch's seam.** `map_seam` has the same form at every caller, the repaired one included.
- **SCALE-1, A-6c-B, A-4c-C.** SCALE-1 changed how a tree page is parsed, A-6c-B the WAL's side, A-4c-C the trackers' tests. By reading, none touches the slots, the list or the entries.
- **S-PHI, 7.33.** §4.4 and §13 step 2 say what the code does; what they lack is A-7b-E-F1.

**Own probe** (scratch `gate_meet.rs`, not on the branch; test machine, PCT depth 3, 1,000 executions for each harness test; all pass on the tip):
- `meet_scope`: the card's own race scenario whole, with its growths, both checkpoints, step 6, a page's and a MapLeaf's eviction and a free, under A-4c-B's tracker.
- `meet_stop`: the same threads and a reader against a stop at any moment. Every thread ends, and with the stop's error or none.
- `meet_pins`: after the homes are set, both MapLeafs can be evicted, and the pages read right.
- `meet_seam`: the repaired seam reports request, grant and release in that order.

I also ran the author's scratch probe `home_scope.rs` on the same machines: all pass. Its `homes_stop` puts the checkpointer to sleep on the new wait under a holder that never lets go, and the stop ends it.

## 3. The whole crate and the Acceptance lines

- **Test machine**, a `git archive` of the tip: `partest: 59 binaries, 0 bad, 633 passed, 0 failed`, the author's numbers. Doc tests 2 passed. Acceptance 1 is these two together; 2 `12 passed`; 3 `6 passed`; 4 `named tests: 9 listed`; 5 `wasm32 build: ok`; 6 `timing words: none`. `cargo fmt --all -- --check` and clippy with and without `--all-targets`, `-D warnings`: clean.
- **This host:** 7 `scope: ok`, in the card's worktree, clean; 8 is the fresh gate.

## 4. Mutants

The list is in the header. For five rows the header gives a count instead of names, since my filter dropped names that a test's own output ran into. `scratch home_scope` caught three of mine with one or two failing tests whose names I did not record.
- **G-HOMES-SKIP-BUSY** tries the MapLeaf's latch and passes the page by if it is busy. That brings fault 2 back whenever a reader or writer holds the latch at that moment. The committed `free_set` and `home_race` pass on it.
- **G-HOMES-PIN-KEPT** keeps the pin, so the MapLeaf can never be evicted. The tracker is blind to it: the pin is a quiet one, which reports nothing.
- **G-HOMES-BEFORE-WALK** sets the homes before the map walk. By reading the images stay right, at the price of epoch copies that §13 step 2 means to avoid.
- **G-SETTLE-NO-MARK**: `step2_free` has asked the mark just before, and a stopped store allocates nothing, so the change stays in memory. Harmless by reading.

My own mutants did not run against the whole crate: `latch_scope` ran only for the first two. Rows from three machine calls are void and not used here: one call met its time limit, two met a full disk. Their mutants ran again to the end.

## 5. The first gate's follow-ups

None is answered by the replay, since the two commits are unchanged. By QUEUE they have places: F1 in card S-CHI, F2 in A-7b-F2, F3 in A-7c-A.

## Follow-ups

**A-7b-E-F1** (spec; before A-7c-B or any later card builds on §4.4's doubt set). §4.4 "Homes in doubt" and §13 step 2 should say: *a home in doubt may be the page's current home. An evictor that recorded its write in the list, and had not yet set the entry when the map phase set it to that same slot, supersedes the slot it has just written. The next settling ends the doubt and frees nothing, since image `k` names the slot.* The table of places needs the row too. On this base the words are absent; S-CHI is to bring them.

**A-7b-E-F2** (tests only; before A-7c-A merges). (a) A home in the grown part of the file is superseded in a later epoch, and settled: mutants DOUBT-NO-GROW and SETTLE-SKIPS-LAST. (b) In `current_homes_race`, count the executions in which a writer changes the entry between the checkpointer's look and its change, or an equivalent placed schedule, and assert that the count is above 0; assert the printed window count above 0 too.

**A-7b-E-F3** (code duty and test; before A-7c-A merges). A checkpoint that ended between step 2 and step 6 must never be followed by another step 2 in the same store. A-7c-A needs a test that fails each call between the two and sees the next checkpoint refused.

**A-7b-E-F4** (tests only; before A-7c-A merges; it fits A-7b-F2). The setting of the current homes meets a busy latch. (a) A thread holds the MapLeaf's latch when the checkpointer comes for it and lets go afterwards: the checkpointer waits and the entry is then the image's slot (G-HOMES-SKIP-BUSY). (b) The same with a holder that never lets go, and a stop: the wait ends. (c) After the homes are set, their MapLeafs can be evicted (G-HOMES-PIN-KEPT). (d) The homes are set after the map walk (G-HOMES-BEFORE-WALK). Models: `homes_stop` in the author's `r2/probe`, `meet_pins` in this gate's `gate_meet.rs`. The product is right in each today.

## Not run

The first gate's judge and its own 8 mutants on this tip, as the commits it judged are unchanged; my mutants against the other test files; the merge with cards still in their gates (S-CHI, A-7b-F1); a real open, a crash and reopen; Miri and sanitizers.

Evidence: `~/.cache/nv3-review/gate-A-7b-E-2/` (`fg.*`, `call1.out`, `mutC.out`, `mutD.out`, `mutF.out`, `mutG.out`, `gate_meet.rs`, `kit/`).
