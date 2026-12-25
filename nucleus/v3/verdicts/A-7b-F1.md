Card: A-7b-F1
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-A-7b-F1-gate-1 (Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 847a9f79ac6a1a5d45d1d5dc2fe6dfc0d0496e3b
Mutants: COPY-CLEAN-MAPLEAF -> writers_past_f, clean_mapleafs_past_f, taken_rules and 11 more | KEPT-HOME-FREED -> kept_home_race, kept_home_places and 10 more | KEPT-HOME-UNREAD -> kept_home_race, taken_after_read and 9 more | KEPT-HOME-LOST -> kept_home_race, kept_home_places and 6 more | KEPT-NOT-CLEARED -> kept_home_race, kept_home_places and 3 more | KEEPS-LISTED -> kept_home_places, listed_home_kept and 4 more | KEEPS-AFTER-TAKE -> home_replaced_after_take | KEPT-UNDER-NEWER, record half -> writers_past_f, row_i_free_exact, t_step2_record, t_step2_record_order; copy half -> kept_home_places, taken_after_read and 4 more | TAKEN-ENDS-EARLY -> current_home_kept, current_homes_race, kept_home_race | LIST-DUPLICATE-ALLOWED -> image_list_rules, reserve_table, claim_refused_copy_stays_findable | SLOT-NO-RECHECK -> taken_after_read, t_step2_take and 5 more | TAKEN-BEFORE-READ -> taken_after_read, t_step2_take and 6 more | RECHECK-IGNORES-RECORD -> recheck_sees_record, get_tail_after_sort, t_step2_record | NULL-BASE-UNCHECKED -> null_base_rechecked, t_step2_record_null and 2 more | KEPT-WRITES-OVER -> kept_place_taken | KEPT-EPOCH-COMPARED -> kept_home_of_epoch_zero | KEPT-NO-RECHECK -> t_step2_record, t_step2_record_order, kept_home_race | the gate's own: G-KEEPS-ANY-EPOCH -> kept_home_places, kept_home_race and 3 more | G-KEPT-NOT-STORED -> kept_home_places and 12 more | G-FREED-ONLY-IF-SOURCE -> kept_home_places, t_step2_record and 3 more | G-FREED-BEFORE-READ -> kept_home_race | G-KEPT-NO-COPY-LOOK -> kept_home_race | G-KEPT-NO-RECORD-LOOK -> t_step2_record | G-KEEP-LOOKS-EARLY -> UNCAUGHT (A-7b-F1-F1)
Followups: A-7b-F1-F1

## Verdict in brief

The code does what S-STORE 7.34 says. I found no fault in it: in every state my judge reached, image `k` had the content of its flip, and no slot was lost, freed twice or read after its reuse. One rule of §4.4 has no test: the keep decision falls in the hold that sets the ref. The code keeps that rule.

It closes A-7b-F1, S-CHI-F1 (the test; its words are for the next spec card, as the queue has it) and S-CHI-F2.

## Gate run (this host)

`fresh-gate.sh` of scaffold f86dfc0ddad05f0aadc8e3c142731773ee3b1314, extracted by a shallow `--no-local` clone.
`fresh-gate: commit 847a9f79ac6a1a5d45d1d5dc2fe6dfc0d0496e3b`, `fresh-gate: base f86dfc0ddad05f0aadc8e3c142731773ee3b1314`, `fresh-gate: checks passed (5310 files hashed in 3.46 s)`, `run-tests: 125 of 125 ok in 2481 s`, every step EXIT=0, `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Stderr: `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`.
A first start, still waiting for its slot, ended with my session at the usage limit. It printed nothing and is no result.

## 1. The code against S-STORE 7.34

**Who frees a MapLeaf's slot.**

| Slot | Freed by | Why once |
|---|---|---|
| kept home | M5, whatever the source was | E6 answers `true`, so `supersede_mapleaf` leaves it alone; M5 frees it and nulls the place in one hold of the MapInner's latch |
| home the list names | M5, unless it is current or pending | `keeps` refuses a MapLeaf with a record, so no slot is both kept and listed |
| home from the open | step 6 | its epoch is at most the opened image's, below `k`, so it is never kept |
| any other | E6 | the MapLeaf is taken, or the home's epoch is not `k`, or a record holds the content |

- **The choice** is made in the hold that sets the ref, before the pending mark is cleared: list open for the old ref's epoch, MapLeaf not taken, no record. A null ref is never kept.
- **The order of looks**: copy, frame, copy again, record, kept home, current home, image ref, as in §13 step 2.
- **The re-check** of a kept base skips only the look at the refs. The looks for a frame, a copy and a record stay.
- **M5 reaches every kept home.** A kept home has epoch `k`, so its MapLeaf has content of epoch `k`, is part of the map at the flip and is always written. A MapLeaf made after the flip has no such home.
- **The take** from a copy or a frame does not hold the MapInner's latch. An E6 between that take and M5 may still keep the home; M5 comes later and frees it.
- **Ruling 7**: `close` is the only place that resets `taken_to`; it runs after `set_current_homes` and sets `last_built` in the same hold.
- **A failure** in E6 or the map phase is raised and stops the store. Kept homes are in memory only.

## 2. The gate's own judge (test machines)

`~/.cache/nv3-review/gate-A-7b-F1/gate_judge.rs`. It has its own reader of the image, log of writes and count of slots. It uses the older drivers `s1_flip` and `s3_new_page` and the harness, and nothing this card added. Before every page write it reads the newest finished image back whole, which is a crash at that point, and refuses a write into a slot of the last two images. At rest it compares every image with the log and every slot with those that are named.

| Part | Runs on the tip | Result |
|---|---|---|
| Races under shuttle: two writers and an evictor beside two checkpoints; start states and programs drawn anew each time | 24,000 (PCT at depths 3 to 6, and random) | clean |
| One MapLeaf in 8 start states, with programs at one or two of the numbered events of a checkpoint, every pair | 110,936 | clean |
| The n-th file call fails, for every n | 22,000, of which 20,908 stopped the store | clean: the last images whole, no work after the stop |

The races held 152 claims of copies and 3,464 times a MapLeaf's slot was chosen twice in a row.
**It can fail.** Its races alone catch 12 of the card's 17 mutants (KEPT-UNDER-NEWER in both halves, the record half as a loop that never ends) and five of my own.
**What it does not reach**: the record look of the re-check (RECHECK-IGNORES-RECORD, G-KEPT-NO-RECORD-LOOK) and G-KEEP-LOOKS-EARLY pass its 12,000 races. The pair runs on these three were cut by their time limit without a finding, so they say nothing about them. The card's `t_step2_record` has the first two; the third is the follow-up.
**Its own faults on the way**: the first form logged a new page after its making and called right images wrong; I corrected it and ran everything again.

## 3. The departures

- *`set_mapleaf_ref` refuses a second kept home of any epoch*: it is what S-CHI-F2 asks. It asks whether the place is null and compares no epochs. Both wrong forms are caught.
- *`taken_after_read` and `t_step2_take` require exactly two choices*: right. The home's bytes are now good either way, so only the second choice shows that the re-check found the move. Both catch SLOT-NO-RECHECK and TAKEN-BEFORE-READ.
- *`ListProbe::open_for`*: a test's way to image 0, which no flip opens. It calls the list's own function unchanged; the api-surface step passes.

**Ruling 4** (test machine). I ran 50 pairs of a changed row and a mutant it was for; all 50 are red, each by the named row alone. One more, TAKEN-NEVER on `touch_check_table`, passes. The implementer's base run shows the same there: nothing is taken in that test, its doc now says so, and `taken_rules` catches it. The two-record cases of `map_frees_rewritten_list_slot` went because no second record can arise.

## 4. Mutants (test machines)

I read the implementer's switches line by line against the card's definitions, then ran them on the tip's own sources: each of the 17 against six whole test binaries, with the unmutated build green beside them. All 17 are caught. `recheck_order` hangs on SLOT-NO-RECHECK, as the card says; other rows catch it. Seven more are my own; the card's tests catch six.
Every result here is of a run that ended with `vm-rc=0`. Runs that a time limit or a lost machine cut were repeated, except the judge's pair runs on mutants (section 2), on which no result here rests.

## 5. The merge (test machines)

| Tree | Result |
|---|---|
| scaffold f86dfc0d with A-6c-C f1747a4d and the tip | merges clean; 60 binaries, 650 passed, 0 failed; doc tests, clippy and wasm32 pass |
| scaffold 7fbe6e6f, which holds S-CHI, A-6c-C and A-5-B, with the tip | merges clean; 62 binaries, 665 passed, 0 failed; doc tests, clippy and wasm32 pass |

## 6. Acceptance and scope

Every line passes: the crate (61 results, 642 passed, 0 failed), `image_list` 2, `free_set` 15, 5 named tests, wasm32 and the timing words on a test machine; the scope line on a clone here (`scope: ok`); `gate.sh` as the fresh gate. All 16 files are in Touch only; no `docs/` edit, no `unsafe`, no new `unwrap` or `panic!` outside tests.

## Follow-up

**A-7b-F1-F1** (test; A-7b-F2 can take it, before A-7c-A merges). §4.4: the write "decides, in the hold of the MapInner's latch that sets the new ref, whether to keep the old home". Mutant G-KEEP-LOOKS-EARLY reads "not taken" before that latch and decides on it. If the map phase takes the MapLeaf and passes M5 between the two, the home is kept after M5 and outlives the checkpoint: its slot is lost, and by §4.4 the next kept home of that MapLeaf is XX000. No test of the card fails on it, and 12,000 of my races do not either. A placed test does: hold E6 at `MapLeafRefLatching` until `MapBuilt` of the same MapLeaf, then let E6 end before the map phase goes on. The old home must then be free, or already the slot of the MapInner's page, which takes the lowest free slot. The test is written in `~/.cache/nv3-review/gate-A-7b-F1/gate_late.rs`: green on the tip, red on this mutant and on KEEPS-AFTER-TAKE, which now has one net only.

## NIT

- NIT: `imagelist.rs`: `map_records` still writes into a slice and answers a count, and `clear_pending` loops over an array of one.
- NIT: `kept_home_race` sees KEEPS-AFTER-TAKE in none of its 1,000 executions (accepted by ruling 2).

## Not run

A crash with a real open (A-7d), a store with homes from an open beside kept homes under the judge, `cargo doc -D warnings`, and A-7c-A's patch on this tip (the implementer reports it applies and passes).
