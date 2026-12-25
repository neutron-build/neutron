Card: A-4c-F1
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude session 4c52a7ee-2034-4fe7-8bfb-f76098f12c01 (a review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3); it wrote neither the card nor its commits; independent P gate, risk tier R
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 25e82ff2f76fc22e4aacc6be403f81e9f92da2d2
Mutants: the card's 19 and the implementer's PAGE-LEN-SILENT -> 20 of 20 caught, each by the test the card or RESULT names | this gate's: NO-UNHELD -> poison_wait_unpin | NO-SETTLED -> poison_wait_load, poison_wait_settled | NO-GATE -> poison_wait_gate_shared, poison_wait_gate_exclusive, poison_wait_flip | OWN-ERROR-ONCE -> refused_calls_walk_once | READ-NEVER -> refused_calls_walk_once, read_broadcasts_after_releasing | PIN-WALKS-UNDER-TABLE -> drop_marks_reach_pin | LATCH-MARK-OUTSIDE -> latch_mark_wakeup, t_poison_wakeup_race_latch | GATE-SHARED-MARK-OUTSIDE, GATE-EXCL-MARK-OUTSIDE -> t_poison_wakeup_race_gate | CELL-MARK-OUTSIDE, SETTLED-MARK-OUTSIDE, LOAD-MARK-OUTSIDE, UNHELD-MARK-OUTSIDE -> UNCAUGHT by the card's five binaries (this gate's judge catches each; A-4c-F1-F2) | PAGELEN-NO-RAISE, RESERVE-FREE-NO-RAISE -> UNCAUGHT (NIT-1, NIT-2) | TOLD-BEFORE-WALK -> UNCAUGHT, equivalent (NIT-3)
Followups: A-4c-F1-F1, A-4c-F1-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** (this verdict covers A-4c-F2 too). No defect found in the product code. Every broadcast the card takes away follows a whole walk that found the mark, and at every sleeper of the pool the mark's test and the sleep lie under one hold of the mutex that walk takes. What is missing is a test of that second fact for four of the queues.

"TM" below: run on a test machine, output ending in `vm-rc=0`. The rest ran on the laptop.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh`, extracted at `f86dfc0ddad05f0aadc8e3c142731773ee3b1314`, `gate` slot, `CPUWeight=10000`, `CARGO_BUILD_JOBS=4`.
- `fresh-gate: commit 25e82ff2f76fc22e4aacc6be403f81e9f92da2d2`; `fresh-gate: base f86dfc0ddad05f0aadc8e3c142731773ee3b1314`; `fresh-gate: checks passed (5309 files hashed in 6.50 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. All 59 `nucleus-store` entries ok.
- Literal last line: `GATE EXIT=0`. Stderr holds one line, `sh: 0: getcwd() failed: No such file or directory`.
- A first run was killed from outside (a session restart) after 1 of 124 binaries. It is no result, and was run again whole.

## 1. Who sleeps, who marks (this gate's own reading)

| Sleeper | Mark tested and asleep under |
|---|---|
| `pin_with`'s load wait; `wait_settled` | the table mutex, `settled` |
| `wait_unheld` | the table mutex, `unheld` |
| `gate_shared` (`wait_for_flip` with it), `gate_exclusive` | the gate's mutex, `changed` |
| `Latch::latch_with`: every frame, the reserve's too | the latch's own mutex, `wake` |
| `BodyCell::take_then`: every map latch | the cell's mutex, `wake` |

- No other wait of the pool exists in `src`. `take_unchecked` tests no mark (S-STORE §9.2 item 3 allows it) and ends by the holder's give-back; a failed give-back is an own error, so it walks. The WAL writer's `progressed` is not the pool's.
- A cell made after a walk passed the node list: its maker takes the list's mutex after the walk did, so its waiters see the mark.
- **`told` too early:** no. The mark is one-shot, it is read before the first queue, and `told` is stored after the last. Once `told` is set, any later mark changes nothing, so a missed marker matters only before it, and there every refused call that ends through `wake_after` still walks.
- **Marks nobody sees:** `Drop`s: 15, none beyond the card's list. Errors raised and dropped: only `set_slot_hook` (A-4c-F1-F1).
- **Deadlock:** none of the new broadcasts runs under an internal mutex. PIN-WALKS-UNDER-TABLE shows that the tests see it when one does.

## 2. This gate's judge (TM)

`gate_judge.rs`: eight sleepers at once (latch shared and exclusive, map latch, load, settled, gate shared and exclusive, flip); two asleep for an unheld frame; step 2 on a reserve frame. No holder lets go before all are back. Marks at any moment by one or two makers of six kinds (silent, own error, broken pin, broken reservation, broken reserve frame, a pin dropped by a panicking thread), beside up to two walks. 17 forms, each 1,000 executions of PCT at depth 5 and 1,000 random: no deadlock, no wrong answer.

On real threads, a real unwinding through a map latch and a pin, two sleepers: 0 of 400 rounds left one asleep.

Two failures on the way were the judge's own, both traced: it pinned a page whose MapLeaf needed the map latch it held itself; and on the one-caller fixture a second waiter got `latch waiter queue full` (XX000), which the test dropped. The second is the card's Notes, class 2: an outside caller that drops an error. A sleeper then stays asleep until the next call that walks, and `latch_leaf_parent` does not (open point 4). The base has the same behaviour.

## 3. The merge

- **On the three tips the brief names:** A-5-B `b9fdc44033f490c75832fcccbf20b44c413b0f07` and A-7b-E `5bd609bc478c0ab903195a0333814ac2a4dbbcc5` merge without a conflict; git re-binds the hunk of `btree/alloc.rs` itself. A-5-D `e26f5788bf68c64c8efba1259e7deb9cf37814a1` conflicts with A-5-B, not with this card, in `btree/chain.rs` and `btree/mod.rs`; the resolution is that of A-5-D's gate. Tree `65832565252ccbc019217099c899f901421cbd69`, the same as that gate's own. TM: `poison_reach` 14, `latch_mark` 6, `btree_read` 12, `fs_harness` 22, `btree_chain_write` 12, `btree_restart` 6, the library's 14: 0 failed; clippy and wasm32 clean.
- **On today's scaffold** `7fbe6e6f910e4f7af365af8830e153b50ecd4ba7` (it holds A-5-B now) the card merges without a conflict, tree `4aa754a29f4da8553cbd30b24754d86f4a0c25f0`. With A-7b-E and A-5-D on top, and the same resolution, TM: the same seven binaries, 86 passed, 0 failed; clippy and wasm32 clean.
- Work 0's search on both merged trees: no new `Drop`, no new wait.
- The resolution: `~/.cache/nv3-review/gate-A-4c-F1/resolution-chain-mod-onto-A-4c-F1+A-5-B+A-7b-E.patch`; it applies to the tree of this card with A-5-B and A-7b-E.

## 4. Acceptance

- `cargo test -q -p nucleus-store` (TM): exit 0; 641 passed, 0 failed, the doc tests among them.
- The `poison_reach` line (TM): `test result: ok. 14 passed; 0 failed; ...`. The `latch_mark` line (TM): `test result: ok. 6 passed; 0 failed; ...`. The wasm32 line (TM): `wasm32 build: ok`.
- `refused calls: ok` and `scope: ok`, on the laptop. No `unsafe`, `allow`, `unwrap`, `expect`, `panic!` or environment read among the added lines of `src`.
- `scripts/gate.sh`: the gate run above.

## Findings

DEFECT: none that blocks.

NIT-1: PAGELEN-NO-RAISE: no test has `page_len` meet an error of its own (a poisoned latch); the broadcast is made either way.
NIT-2: `reserve_free`'s two raises have no seam. It does not matter: the index comes from the draw, the slots never change in number, and without the raise there is no mark and so no silent one. RESERVE-FREE-NO-RAISE covers the second.
NIT-3: TOLD-BEFORE-WALK (`told` set before the first queue by a walk that found the mark) is caught by nothing and loses no sleeper: that walk still goes on. It breaks rule 5 of the Notes in wording alone, unless a walk can end half-way.
NIT-4: `broadcast_cells` stops at a poisoned node list and `told` is set all the same; a later walk would stop there too.

## Follow-ups

- **A-4c-F1-F1** (tier P; the next card that edits `buf/wb.rs`): `set_slot_hook` (`test-hooks` only) drops the error of `slots()`, which marks on a pool without write-back, and tells nobody. Return the error, or end through `after_nothing`.
- **A-4c-F1-F2** (tier P, tests only; before SCALE-2A or SCALE-2B moves these sleepers): a lost-wakeup race for the four waits that have none: the load wait, `wait_settled`, `wait_unheld` and the map latch. Ruling 1 rests on the mark's test and the sleep lying under one hold of the mutex, and since this card no later refused call makes up for a wait where they do not. S-STORE §15.1's `t_poison_wakeup_race` (POISON-LOST-WAKEUP) names only the latch and the gate waits for A-4c, and the tests of the other four mark only once the sleeper is parked. Mutants CELL-, SETTLED-, LOAD- and UNHELD-MARK-OUTSIDE (the mutex let go and taken again between the test and the sleep) pass `poison_reach`, `latch_mark`, `btree_read`, `fs_harness` and `fs_race`. This gate's `all_kinds` and `unheld` catch each. The rows of §15.1 go with the ones already ruled into the next S-STORE card.

## Not run

The uncaught mutants ran against `poison_reach`, `latch_mark`, `btree_read`, `fs_harness` and `fs_race`, not the rest of the crate; the other mutants against the tests named. The merged trees got seven binaries, clippy and wasm32: no `fmt`, no full crate, no gate. The judge has no form for the map phase's wait on a MapInner (the card's `broadcast_reaches_map_phase` has) nor for a broken map latch or in-flight entry. A panic inside a `Drop` while another unwinds was not tried; the panic form is a guard dropped by a panicking thread. No time was measured. Three calls of this gate's mutants ended at their time limit or were killed; none is counted, each was run again.

Evidence: `~/.cache/nv3-review/gate-A-4c-F1/` (`fresh.*`, `cardmut.log`, `fast-*.log`, `judge*.log`, `gate_judge.rs`, `merge*.log`, `accept.log`).
