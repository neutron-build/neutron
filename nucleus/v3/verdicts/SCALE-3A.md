Card: SCALE-3A
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude session 15b30d01-0b2b-449f-a6cf-a8e73df3fd1a (a review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3); it wrote neither the card nor its commits; independent P gate, risk tier R
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 14d87031acef2f07f5d7a8dc6a24b9d4da5c0ac4
Mutants: the card's 12 of 12 caught: GATE-LAST-OUT-SILENT -> all four t_gate_wakes_*, gate_wait_wakeups | GATE-WAKES-ALWAYS -> t_gate_wakes_steered, t_gate_wakes_ops, gate_wait_wakeups | GATE-WAKES-LAST-ALWAYS -> t_gate_wakes_steered, t_gate_wakes_ops | GATE-WAKES-WHILE-WAITED -> t_gate_wakes_steered, t_gate_wakes_ops, gate_wait_wakeups | FLIPGUARD-NO-NOTIFY -> all four, gate_wait_wakeups | GATE-SHARED-NO-RETEST -> t_gate_wakes_ops, t_gate_wakes_flips, gate_wait_wakeups | GATE-EXCL-NO-RETEST -> t_gate_wakes_flips, gate_wait_wakeups | GATE-BEFORE-LATCHES -> row_i_latch_writers, row_i_latch_paths, t_latch_scope_two_leaves, t_latch_scope_floor | GATE-BEFORE-LATCHES-RESTART -> t_latch_scope_floor, row_i_latch_paths | GATE-TWICE, GATE-TWICE-TRY -> five tests of latch_scope | GATE-ESCAPES -> four tests of latch_scope || this gate's: OWN-NOTIFY-ONE -> t_gate_wakes_flips, t_gate_wakes_ops, gate_wait_wakeups | OWN-LAST-OUT-ONE-FLIP -> t_gate_wakes_flips, gate_wait_wakeups | OWN-LAST-OUT-BEFORE-LOWER -> all four, gate_wait_wakeups | OWN-GATE-AFTER-PATH-ONLY -> four tests of latch_scope | OWN-MARK-LEAVE-SILENT -> UNCAUGHT, equivalent (NIT-1) | OWN-TRACKER-NO-LOWER -> UNCAUGHT by latch_scope (NIT-2)
Followups: none

## Verdict in brief

No leave that has stopped waking leaves anybody asleep who could go on. The tracker sees everything it saw before and one order more, and it reports no sound order. Every Acceptance line holds.

This card stands on A-4c-F1 (25e82ff2f76fc22e4aacc6be403f81e9f92da2d2), which must merge first.

## 1. The wake rule, by reading

Every change of `shared`, `exclusive` and `waiting_exclusive` is in `gate.rs`, under the gate's mutex.

| Change | Whom it could let in | Wake |
|---|---|---|
| a shared hold drops | A shared request waits only while a flip holds the gate or is registered (G1), and this leave changes neither. A registered flip can go on only at `shared == 0`. | iff `last_out`, in the same hold |
| `grant_shared` gives back on the mark | nobody: the count rose and fell in one hold, at which no flip was registered | none needed |
| a flip registers | nobody; it only closes the gate | none needed |
| a flip is granted (`waiting_exclusive` falls, `exclusive` set) | nobody: the gate is held until its guard drops | at the drop |
| a grant given back on the mark; a flip that leaves on the mark | shared requests | all |
| a flip's guard drops | everybody | all |
| a poisoned mutex | nothing is released | the broadcast |

- A flip between its registration and its wait looks at the predicate again under the mutex, so it cannot miss the last leave.
- The two error returns of `grant_exclusive` wake nobody, as before the card. No caller can reach them.
- A mark reaches sleepers by its broadcast (A-4c-F1), no longer by a chance wake from a shared leave. The judge below has marks in six of its scenarios.

## 2. The judge (scratch, run on test machines, each run `vm-rc=0`)

It follows the gate through the probe and refuses any grant, park or release while a wake is owed to a parked waiter. The harness reports deadlocks. The scenarios mix shared holders, tries, overlapping holds, up to three flips, `wait_for_flip`, marks made silently or by `fail_stop`, a flip that ends in an error, and a stand-in for a panicking holder and a panicking flip.

- Nine scenarios, 6,000 executions each (PCT depth 4 and 8, random): 54,000, all clean.
- Exhaustive: one hold and a flip (43 executions), two holds and a flip (484). Three more (two flips; a flip and a flip waiter; a flip and a mark) were cut at their cap of 10,000 and are clean as far as they went, which is not a proof.
- Real panics on OS threads: 600 rounds with four sleepers each, nobody left asleep.
- The judge can fail: with GATE-LAST-OUT-SILENT 11 of its 14 scenarios fail, with OWN-NOTIFY-ONE 7.

A first run of the judge lost its machine (97) and a second was stopped as too large. Neither is counted.

## 3. The two departures in the tests

- **`t_gate_wakes_pair`** now runs `operation()`. The change is right: without a scheduling point between raising and lowering `inside`, its check could not fail. I saw 6,493 executions, exhausted under the cap of 100,000. The card's 1,253 is to be read so.
- **The tracker's `MapUnlatched`.** The count taken at the grant can only fall, so whatever was refused before is refused still. It falls only when fewer MapInners are held than at the grant, so what is held above it was taken under the gate, and no sound order is refused. Fed by hand, the tracker passes 8 sound orders and refuses 7 broken ones, among them the one this change is for (held before the grant, released, another taken, the gate given back).

## 4. Acceptance

| Line | Outcome |
|---|---|
| the whole crate | in the fresh gate, `STEP test EXIT=0` |
| `gate_wakes` | `ok. 4 passed; 0 failed` (test machine) |
| `latch_scope`, `gate rule: ok` | `ok. 8 passed; 0 failed`, `gate rule: ok` (test machine) |
| `one wake: ok` | here |
| `wasm32 build: ok` | test machine |
| `scope: ok` | here, on 14d87031, tree clean |
| `scripts/gate.sh` | by fresh-gate.sh, here |

Fresh gate, with the script extracted from scaffold 7fbe6e6f910e4f7af365af8830e153b50ecd4ba7:

    fresh-gate: commit 14d87031acef2f07f5d7a8dc6a24b9d4da5c0ac4
    fresh-gate: base 7fbe6e6f910e4f7af365af8830e153b50ecd4ba7
    fresh-gate: checks passed (5310 files hashed in 8.49 s)
    fresh-gate: 2 file(s) matched through their eol conversion
    STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
    GATE EXIT=0

An earlier attempt was stopped by a time limit while it waited for the slot; it had not started.

**Merged tree.** 14d87031 merged with scaffold 7fbe6e6f (which has A-5-B) without a conflict: every test of nucleus-store compiles, and `gate_wakes`, `latch_scope`, `fs_harness`, `poison_reach`, `btree_chain` and `btree_chain_write` pass, 65 tests (test machine).

The mutants ran on test machines. Each one built, and each failed by a test's own message. The two batches end with `vm-rc=1`, not 0, because the script exits 1 for a mutant that survives, one in each batch.

## 5. Notes, no card

- NIT-1: a flip that leaves on the mark may stay silent and no test notices. By reading that is equivalent: whoever waits then also leaves on the mark, and the mark's broadcast wakes them.
- NIT-2: no test of the tree feeds the tracker the order its `MapUnlatched` change is for, as RESULT says. The change only sharpens a test tool, and the hand-fed judge catches its loss.
- NIT-3: the tracker counts MapInners and does not name them. With one held before the grant and one taken under it at once, letting the older go first would pass. A blocking request for the second is refused already by the rule `map`.
- NIT-4: the card cites S-STORE 7.32; the file is at 7.33, with the quoted sentence unchanged.
